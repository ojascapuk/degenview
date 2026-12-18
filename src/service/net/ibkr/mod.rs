//! Loopback TCP session manager for the Interactive Brokers TWS / IB Gateway socket API.
//!
//! Only `service::net` opens TCP sockets (`layout_tests::only_the_network_layer_opens_connections`).
//! Connections are restricted to loopback hosts (`127.0.0.1`, `::1`, `localhost`) so unencrypted
//! TWS protocol traffic never leaves the machine.

mod config;
mod history;
mod quotes;
pub use config::IbkrConfig;
pub(crate) use quotes::Prices;
#[cfg(test)]
pub(crate) mod fake;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use degenview_ibkr_wire::WireError;
use degenview_ibkr_wire::decode::{Incoming, decode_handshake, decode_message};
use degenview_ibkr_wire::encode::{self, HistoricalDataParams};
use degenview_ibkr_wire::frame::{
    MIN_SERVER_VERSION, encode_handshake_request, read_frame, split_fields, write_raw,
};
use degenview_ibkr_wire::types::{
    AccountSummaryMsg, Bar, CommissionMsg, Contract, ContractDetailsInfo, ExecutionMsg,
    GatewayError, OpenOrderMsg, OrderRequest, OrderStateInfo, OrderStatusMsg, PositionMsg,
    SymbolMatch,
};
use degenview_market_core::lock::lock;

/// Loopback target for IB Gateway (`4001` live / `4002` paper) or TWS (`7496` live / `7497` paper).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IbkrEndpoint {
    pub host: String,
    pub port: u16,
    pub client_id: i32,
}

impl IbkrEndpoint {
    #[cfg(test)]
    pub fn localhost(port: u16, client_id: i32) -> Self {
        Self {
            host: "127.0.0.1".to_owned(),
            port,
            client_id,
        }
    }
}

/// Returns `true` only for loopback hosts (`127.0.0.1`, `::1`, `[::1]`, `localhost`).
pub fn is_loopback_host(host: &str) -> bool {
    let trimmed = host.trim();
    trimmed.eq_ignore_ascii_case("localhost")
        || trimmed == "127.0.0.1"
        || trimmed == "::1"
        || trimmed == "[::1]"
}

fn resolve_loopback_addr(host: &str, port: u16) -> Result<SocketAddr, IbkrNetError> {
    let trimmed = host.trim();
    if trimmed.eq_ignore_ascii_case("localhost") || trimmed == "127.0.0.1" {
        Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port))
    } else if trimmed == "::1" || trimmed == "[::1]" {
        Ok(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), port))
    } else {
        Err(IbkrNetError::NonLoopbackHost(trimmed.to_owned()))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum IbkrNetError {
    #[error("IB Gateway host {0:?} refused: only loopback addresses are allowed")]
    NonLoopbackHost(String),
    #[error("I/O error communicating with IB Gateway: {0}")]
    Io(#[from] io::Error),
    #[error("wire protocol error: {0}")]
    Wire(#[from] WireError),
    #[error("IB Gateway error {code}: {message}")]
    Gateway { code: i32, message: String },
    #[error("IB Gateway timed out waiting for {0}")]
    Timeout(&'static str),
    #[error("IB Gateway connection closed")]
    Disconnected,
    #[error("IB Gateway historical data pacing limit reached")]
    PacingLimit,
}

impl From<GatewayError> for IbkrNetError {
    fn from(err: GatewayError) -> Self {
        Self::Gateway {
            code: err.code,
            message: err.message,
        }
    }
}

/// Snapshot quote aggregated from TWS `TickPrice` / `TickSize` callbacks.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TickQuote {
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub last: Option<f64>,
    pub close: Option<f64>,
}

/// Streaming events pushed to subscribers (broker account runtime, live chart bars, etc.).
#[derive(Clone, Debug, PartialEq)]
pub enum GatewayEvent {
    OpenOrder(Box<OpenOrderMsg>),
    OrderStatus(OrderStatusMsg),
    Execution(Box<ExecutionMsg>),
    Commission(CommissionMsg),
    HistoricalBar { req_id: i32, bar: Bar },
    Error(GatewayError),
    Disconnected(String),
}

#[derive(Default)]
struct ReadyState {
    next_valid_id: Option<i32>,
    accounts: Option<Vec<String>>,
    fatal_error: Option<String>,
}

type PendingList<T> = (Vec<T>, Sender<Result<Vec<T>, GatewayError>>);
type PendingExecutions = (
    Vec<ExecutionMsg>,
    Vec<CommissionMsg>,
    Sender<Result<(Vec<ExecutionMsg>, Vec<CommissionMsg>), GatewayError>>,
);

#[derive(Default)]
struct Router {
    prices: HashMap<i32, quotes::Subscription>,
    streams: HashMap<i32, history::Subscription>,
    streaming_refused: bool,
    backend_down: Option<GatewayError>,
    us_history: Option<Result<(), GatewayError>>,
    us_quotes: Option<Result<(), GatewayError>>,
    symbol_samples: HashMap<i32, Sender<Result<Vec<SymbolMatch>, GatewayError>>>,
    contract_details: HashMap<i32, PendingList<ContractDetailsInfo>>,
    historical: HashMap<i32, Sender<Result<Vec<Bar>, GatewayError>>>,
    quotes: HashMap<i32, (TickQuote, Sender<Result<TickQuote, GatewayError>>)>,
    account_summary: HashMap<i32, PendingList<AccountSummaryMsg>>,
    executions: HashMap<i32, PendingExecutions>,
    what_if: HashMap<i32, Sender<Result<OrderStateInfo, GatewayError>>>,
    open_orders: Option<PendingList<OpenOrderMsg>>,
    positions: Option<PendingList<PositionMsg>>,
    subscribers: Vec<Sender<GatewayEvent>>,
}

struct SharedState {
    server_version: i32,
    next_req_id: AtomicI32,
    next_order_id: AtomicI32,
    connected: AtomicBool,
    stop: AtomicBool,
    accounts: Mutex<Vec<String>>,
    last_error: Mutex<Option<String>>,
    ready: (Mutex<ReadyState>, Condvar),
    router: Mutex<Router>,
    farm_changed: Condvar,
    history: history::Scheduler,
}

impl SharedState {
    fn next_req_id(&self) -> i32 {
        self.next_req_id.fetch_add(1, Ordering::AcqRel)
    }

    /// Consumes a fresh order ID (IB Gateway treats both live orders and `whatIf` previews as
    /// consuming an order ID).
    fn allocate_order_id(&self) -> i32 {
        self.next_order_id.fetch_add(1, Ordering::AcqRel)
    }
}

/// Active loopback TCP session with TWS or IB Gateway.
pub struct IbkrClient {
    pub config: IbkrConfig,
    writer: Mutex<TcpStream>,
    stream_ctl: TcpStream,
    shared: Arc<SharedState>,
    open_orders_gate: Mutex<()>,
    positions_gate: Mutex<()>,
    reader_thread: Mutex<Option<JoinHandle<()>>>,
}

impl IbkrClient {
    /// Connects to a loopback IB Gateway/TWS socket, performs the `API\0` handshake, sends
    /// `startApi`, and waits for `NextValidId` and `ManagedAccounts`.
    pub fn connect(endpoint: IbkrEndpoint, config: IbkrConfig) -> Result<Self, IbkrNetError> {
        let addr = resolve_loopback_addr(&endpoint.host, endpoint.port)?;
        let mut stream =
            TcpStream::connect_timeout(&addr, Duration::from_secs(config.connect_secs))?;
        stream.set_nodelay(true)?;
        let timeout = Duration::from_secs(config.handshake_secs);
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(Duration::from_secs(config.write_secs)))?;

        write_raw(&mut stream, &encode_handshake_request())?;
        let hs_payload = read_frame(&mut stream)?;
        let handshake = decode_handshake(&hs_payload)?;
        if handshake.server_version < MIN_SERVER_VERSION {
            return Err(IbkrNetError::Wire(WireError::UnsupportedServerVersion(
                handshake.server_version,
                MIN_SERVER_VERSION,
            )));
        }

        // A timeout halfway through read_exact would discard a partial frame. Drop shuts
        // down both socket halves to wake the reader, even when no data is arriving.
        stream.set_read_timeout(None)?;
        let mut reader_stream = stream.try_clone()?;
        let stream_ctl = stream.try_clone()?;

        write_raw(&mut stream, &encode::start_api(endpoint.client_id)?)?;

        let shared = Arc::new(SharedState {
            server_version: handshake.server_version,
            next_req_id: AtomicI32::new(1),
            next_order_id: AtomicI32::new(1),
            connected: AtomicBool::new(true),
            stop: AtomicBool::new(false),
            accounts: Mutex::new(Vec::new()),
            last_error: Mutex::new(None),
            ready: (Mutex::new(ReadyState::default()), Condvar::new()),
            router: Mutex::new(Router::default()),
            farm_changed: Condvar::new(),
            history: history::Scheduler::default(),
        });

        let reader_shared = Arc::clone(&shared);
        let handle = std::thread::Builder::new()
            .name("ibkr-reader".to_owned())
            .spawn(move || reader_loop(&mut reader_stream, &reader_shared))?;

        let client = Self {
            config,
            writer: Mutex::new(stream),
            stream_ctl,
            shared,
            open_orders_gate: Mutex::new(()),
            positions_gate: Mutex::new(()),
            reader_thread: Mutex::new(Some(handle)),
        };

        client.wait_until_ready(timeout)?;
        // IB Gateway refuses API messages arriving before `startApi` is accepted.
        client.send_frame(&encode::req_market_data_type(config.market_data_type)?)?;
        Ok(client)
    }

    fn wait_until_ready(&self, timeout: Duration) -> Result<(), IbkrNetError> {
        let deadline = Instant::now() + timeout;
        let (lock_state, cvar) = &self.shared.ready;
        let mut state = lock(lock_state);
        while state.next_valid_id.is_none() || state.accounts.is_none() {
            if let Some(err) = &state.fatal_error {
                return Err(IbkrNetError::Gateway {
                    code: -1,
                    message: err.clone(),
                });
            }
            if !self.shared.connected.load(Ordering::Acquire) {
                return Err(IbkrNetError::Disconnected);
            }
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                return Err(IbkrNetError::Timeout("NextValidId / ManagedAccounts"));
            };
            let (next_state, wait_res) = cvar
                .wait_timeout(state, remaining)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            state = next_state;
            if wait_res.timed_out() && (state.next_valid_id.is_none() || state.accounts.is_none()) {
                return Err(IbkrNetError::Timeout("NextValidId / ManagedAccounts"));
            }
        }
        Ok(())
    }

    pub fn is_connected(&self) -> bool {
        self.shared.connected.load(Ordering::Acquire)
    }

    pub fn accounts(&self) -> Vec<String> {
        lock(&self.shared.accounts).clone()
    }

    #[cfg(test)]
    pub fn next_order_id(&self) -> i32 {
        self.shared.next_order_id.load(Ordering::Acquire)
    }

    pub fn subscribe_events(&self) -> Receiver<GatewayEvent> {
        let (tx, rx) = mpsc::channel();
        lock(&self.shared.router).subscribers.push(tx);
        rx
    }

    pub fn matching_symbols(&self, pattern: &str) -> Result<Vec<SymbolMatch>, IbkrNetError> {
        let req_id = self.shared.next_req_id();
        let (tx, rx) = mpsc::channel();
        lock(&self.shared.router).symbol_samples.insert(req_id, tx);
        let send_res = self.send_frame(&encode::req_matching_symbols(req_id, pattern)?);
        if let Err(err) = send_res {
            lock(&self.shared.router).symbol_samples.remove(&req_id);
            return Err(err);
        }
        recv_or_cleanup(
            rx,
            Duration::from_secs(self.config.search_secs),
            "symbol samples",
            || {
                lock(&self.shared.router).symbol_samples.remove(&req_id);
            },
        )
    }

    pub fn contract_details(
        &self,
        contract: &Contract,
    ) -> Result<Vec<ContractDetailsInfo>, IbkrNetError> {
        let req_id = self.shared.next_req_id();
        let (tx, rx) = mpsc::channel();
        lock(&self.shared.router)
            .contract_details
            .insert(req_id, (Vec::new(), tx));
        if let Err(err) = self.send_frame(&encode::req_contract_details(req_id, contract)?) {
            lock(&self.shared.router).contract_details.remove(&req_id);
            return Err(err);
        }
        recv_or_cleanup(
            rx,
            Duration::from_secs(self.config.contract_secs),
            "contract details",
            || {
                lock(&self.shared.router).contract_details.remove(&req_id);
            },
        )
    }

    pub fn historical_bars(
        &self,
        contract: &Contract,
        end_date_time: &str,
        duration: &str,
        bar_size: &str,
        what_to_show: &str,
        use_rth: bool,
    ) -> Result<Vec<Bar>, IbkrNetError> {
        self.request_history(HistoricalDataParams {
            req_id: self.shared.next_req_id(),
            contract,
            end_date_time,
            duration,
            bar_size,
            what_to_show,
            use_rth,
            keep_up_to_date: false,
        })
    }

    pub fn snapshot_quote(&self, contract: &Contract) -> Result<TickQuote, IbkrNetError> {
        let req_id = self.shared.next_req_id();
        let (tx, rx) = mpsc::channel();
        self.market_router(false)?
            .quotes
            .insert(req_id, (TickQuote::default(), tx));
        if let Err(err) = self.send_frame(&encode::req_mkt_data(req_id, contract, true)?) {
            lock(&self.shared.router).quotes.remove(&req_id);
            return Err(err);
        }
        recv_or_cleanup(
            rx,
            Duration::from_secs(self.config.quote_secs),
            "snapshot quote",
            || {
                lock(&self.shared.router).quotes.remove(&req_id);
                let _ = encode::cancel_mkt_data(req_id).and_then(|f| {
                    self.send_frame(&f).map_err(|e| match e {
                        IbkrNetError::Wire(w) => w,
                        other => WireError::Io(io::Error::other(other.to_string())),
                    })
                });
            },
        )
    }

    /// Evaluates margin and commission impact (`whatIf = true`) without placing an order.
    pub fn what_if_order(
        &self,
        contract: &Contract,
        order: &OrderRequest,
    ) -> Result<OrderStateInfo, IbkrNetError> {
        let mut preview_order = order.clone();
        preview_order.what_if = true;
        preview_order.transmit = true;
        let order_id = self.shared.allocate_order_id();
        let (tx, rx) = mpsc::channel();
        lock(&self.shared.router).what_if.insert(order_id, tx);
        let frame = encode::place_order(
            self.shared.server_version,
            order_id,
            contract,
            &preview_order,
        )?;
        if let Err(err) = self.send_frame(&frame) {
            lock(&self.shared.router).what_if.remove(&order_id);
            return Err(err);
        }
        recv_or_cleanup(
            rx,
            Duration::from_secs(self.config.preview_secs),
            "whatIf order preview",
            || {
                lock(&self.shared.router).what_if.remove(&order_id);
            },
        )
    }

    /// Places a new order using a freshly allocated order ID.
    pub fn place_order(
        &self,
        contract: &Contract,
        order: &OrderRequest,
    ) -> Result<i32, IbkrNetError> {
        let order_id = self.shared.allocate_order_id();
        self.place_order_with_id(order_id, contract, order)?;
        Ok(order_id)
    }

    /// Places a new order or modifies an existing open order in place by reusing `order_id`.
    pub fn place_order_with_id(
        &self,
        order_id: i32,
        contract: &Contract,
        order: &OrderRequest,
    ) -> Result<(), IbkrNetError> {
        let mut live_order = order.clone();
        live_order.what_if = false;
        let frame =
            encode::place_order(self.shared.server_version, order_id, contract, &live_order)?;
        self.send_frame(&frame)
    }

    pub fn cancel_order(&self, order_id: i32) -> Result<(), IbkrNetError> {
        self.send_frame(&encode::cancel_order(order_id)?)
    }

    pub fn open_orders(&self) -> Result<Vec<OpenOrderMsg>, IbkrNetError> {
        let _gate = lock(&self.open_orders_gate);
        let (tx, rx) = mpsc::channel();
        {
            let mut router = lock(&self.shared.router);
            router.open_orders = Some((Vec::new(), tx));
        }
        if let Err(err) = self.send_frame(&encode::req_open_orders()?) {
            lock(&self.shared.router).open_orders = None;
            return Err(err);
        }
        recv_or_cleanup(
            rx,
            Duration::from_secs(self.config.account_secs),
            "open orders",
            || {
                lock(&self.shared.router).open_orders = None;
            },
        )
    }

    pub fn executions(
        &self,
        account: &str,
    ) -> Result<(Vec<ExecutionMsg>, Vec<CommissionMsg>), IbkrNetError> {
        let req_id = self.shared.next_req_id();
        let (tx, rx) = mpsc::channel();
        lock(&self.shared.router)
            .executions
            .insert(req_id, (Vec::new(), Vec::new(), tx));
        if let Err(err) = self.send_frame(&encode::req_executions(req_id, account)?) {
            lock(&self.shared.router).executions.remove(&req_id);
            return Err(err);
        }
        recv_or_cleanup(
            rx,
            Duration::from_secs(self.config.account_secs),
            "executions",
            || {
                lock(&self.shared.router).executions.remove(&req_id);
            },
        )
    }

    pub fn positions(&self) -> Result<Vec<PositionMsg>, IbkrNetError> {
        let _gate = lock(&self.positions_gate);
        let (tx, rx) = mpsc::channel();
        {
            let mut router = lock(&self.shared.router);
            router.positions = Some((Vec::new(), tx));
        }
        if let Err(err) = self.send_frame(&encode::req_positions()?) {
            lock(&self.shared.router).positions = None;
            return Err(err);
        }
        let result = recv_or_cleanup(
            rx,
            Duration::from_secs(self.config.account_secs),
            "positions",
            || {
                lock(&self.shared.router).positions = None;
            },
        );
        let _ = encode::cancel_positions().map(|f| self.send_frame(&f));
        result
    }

    pub fn account_summary(&self) -> Result<Vec<AccountSummaryMsg>, IbkrNetError> {
        let req_id = self.shared.next_req_id();
        let (tx, rx) = mpsc::channel();
        lock(&self.shared.router)
            .account_summary
            .insert(req_id, (Vec::new(), tx));
        let tags = "AccountType,NetLiquidation,TotalCashValue,SettledCash,BuyingPower,AvailableFunds,InitMarginReq,MaintMarginReq";
        if let Err(err) = self.send_frame(&encode::req_account_summary(req_id, "All", tags)?) {
            lock(&self.shared.router).account_summary.remove(&req_id);
            return Err(err);
        }
        let result = recv_or_cleanup(
            rx,
            Duration::from_secs(self.config.account_secs),
            "account summary",
            || {
                lock(&self.shared.router).account_summary.remove(&req_id);
            },
        );
        let _ = encode::cancel_account_summary(req_id).map(|f| self.send_frame(&f));
        result
    }

    // The venue currently requests SMART US stocks. Other regional status messages
    // cannot prove that the US farm is ready. Older gateways may omit status entirely.
    fn market_router(
        &self,
        history: bool,
    ) -> Result<std::sync::MutexGuard<'_, Router>, IbkrNetError> {
        let (router, _) = self
            .shared
            .farm_changed
            .wait_timeout_while(
                lock(&self.shared.router),
                Duration::from_millis(self.config.farm_wait_ms),
                |r| {
                    self.is_connected()
                        && r.backend_down.is_none()
                        && if history {
                            r.us_history.is_none()
                        } else {
                            r.us_quotes.is_none()
                        }
                },
            )
            .unwrap_or_else(|e| e.into_inner());
        if !self.is_connected() {
            return Err(IbkrNetError::Disconnected);
        }
        if let Some(err) = &router.backend_down {
            return Err(err.clone().into());
        }
        if let Some(Err(err)) = if history {
            &router.us_history
        } else {
            &router.us_quotes
        } {
            return Err(err.clone().into());
        }
        Ok(router)
    }

    fn send_frame(&self, bytes: &[u8]) -> Result<(), IbkrNetError> {
        if !self.is_connected() {
            return Err(IbkrNetError::Disconnected);
        }
        let mut writer = lock(&self.writer);
        write_raw(&mut *writer, bytes).map_err(IbkrNetError::from)
    }
}

impl Drop for IbkrClient {
    fn drop(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        self.shared.connected.store(false, Ordering::Release);
        let _ = self.stream_ctl.shutdown(Shutdown::Both);
        if let Some(handle) = lock(&self.reader_thread).take() {
            let _ = handle.join();
        }
    }
}

fn recv_or_cleanup<T>(
    rx: Receiver<Result<T, GatewayError>>,
    timeout: Duration,
    what: &'static str,
    cleanup: impl FnOnce(),
) -> Result<T, IbkrNetError> {
    match rx.recv_timeout(timeout) {
        Ok(Ok(val)) => Ok(val),
        Ok(Err(gw)) => Err(gw.into()),
        Err(mpsc::RecvTimeoutError::Timeout) => {
            cleanup();
            Err(IbkrNetError::Timeout(what))
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            cleanup();
            Err(IbkrNetError::Disconnected)
        }
    }
}

fn reader_loop(stream: &mut TcpStream, shared: &SharedState) {
    let reason = loop {
        if shared.stop.load(Ordering::Acquire) {
            break "stopped".to_owned();
        }
        match read_frame(stream) {
            Ok(payload) => match decode_message(&payload) {
                Ok(msg) => dispatch_incoming(msg, shared),
                Err(err) => {
                    let message = err.to_string();
                    *lock(&shared.last_error) = Some(message.clone());
                    if let Some(req_id) = extract_req_id(&payload) {
                        let gw_err = GatewayError {
                            req_id,
                            code: -1,
                            message: format!("wire decode error: {message}"),
                        };
                        let mut router = lock(&shared.router);
                        if let Some(unmatched) = route_req_error(&mut router, gw_err) {
                            broadcast(&mut router.subscribers, GatewayEvent::Error(unmatched));
                        }
                    }
                }
            },
            Err(err) => {
                break err.to_string();
            }
        }
    };

    shared.connected.store(false, Ordering::Release);
    if !shared.stop.load(Ordering::Acquire) {
        *lock(&shared.last_error) = Some(reason.clone());
    }
    {
        let (lock_state, cvar) = &shared.ready;
        let mut state = lock(lock_state);
        if state.fatal_error.is_none() {
            state.fatal_error = Some(reason.clone());
        }
        cvar.notify_all();
    }
    let mut router = lock(&shared.router);
    shared.farm_changed.notify_all();
    // Drop pending request channels so blocked callers fail with Disconnected instead of timing out.
    router.symbol_samples.clear();
    router.contract_details.clear();
    router.historical.clear();
    router.quotes.clear();
    router.account_summary.clear();
    router.executions.clear();
    router.what_if.clear();
    router.open_orders = None;
    router.positions = None;
    broadcast(&mut router.subscribers, GatewayEvent::Disconnected(reason));
}

fn dispatch_incoming(msg: Incoming, shared: &SharedState) {
    match msg {
        Incoming::NextValidId(order_id) => {
            shared.next_order_id.store(order_id, Ordering::Release);
            let (lock_state, cvar) = &shared.ready;
            lock(lock_state).next_valid_id = Some(order_id);
            cvar.notify_all();
        }
        Incoming::ManagedAccounts(accounts) => {
            *lock(&shared.accounts) = accounts.clone();
            let (lock_state, cvar) = &shared.ready;
            lock(lock_state).accounts = Some(accounts);
            cvar.notify_all();
        }
        Incoming::SymbolSamples { req_id, matches } => {
            if let Some(tx) = lock(&shared.router).symbol_samples.remove(&req_id) {
                let _ = tx.send(Ok(matches));
            }
        }
        Incoming::ContractDetails { req_id, details } => {
            if let Some((list, _)) = lock(shared.shared_router())
                .contract_details
                .get_mut(&req_id)
            {
                list.push(*details);
            }
        }
        Incoming::ContractDetailsEnd { req_id } => {
            if let Some((list, tx)) = lock(&shared.router).contract_details.remove(&req_id) {
                let _ = tx.send(Ok(list));
            }
        }
        Incoming::HistoricalData { req_id, bars } => {
            let mut router = lock(&shared.router);
            if let Some(sub) = router.streams.get_mut(&req_id) {
                sub.seed(&bars);
            }
            if let Some(tx) = router.historical.remove(&req_id) {
                let _ = tx.send(Ok(bars));
            }
        }
        Incoming::HistoricalDataUpdate { req_id, bar } => {
            let mut router = lock(&shared.router);
            if let Some(sub) = router.streams.get_mut(&req_id) {
                sub.update(bar);
            }
            broadcast(
                &mut router.subscribers,
                GatewayEvent::HistoricalBar { req_id, bar },
            );
        }
        Incoming::TickPrice {
            req_id,
            tick_type,
            price,
        } => {
            let mut router = lock(&shared.router);
            if let Some(sub) = router.prices.get_mut(&req_id) {
                sub.price(tick_type, price);
            } else if let Some((quote, _)) = router.quotes.get_mut(&req_id) {
                quote.update(tick_type, price);
            }
        }
        Incoming::LastTimestamp { req_id, ms } => {
            if let Some(sub) = lock(&shared.router).prices.get_mut(&req_id) {
                sub.timestamp(ms);
            }
        }
        Incoming::TickSize { .. } => {}
        Incoming::TickSnapshotEnd { req_id } => {
            if let Some((quote, tx)) = lock(&shared.router).quotes.remove(&req_id) {
                let _ = tx.send(Ok(quote));
            }
        }
        Incoming::AccountSummary(item) => {
            if let Some((list, _)) = lock(&shared.router).account_summary.get_mut(&item.req_id) {
                list.push(item);
            }
        }
        Incoming::AccountSummaryEnd { req_id } => {
            if let Some((list, tx)) = lock(&shared.router).account_summary.remove(&req_id) {
                let _ = tx.send(Ok(list));
            }
        }
        Incoming::ExecDetails(exec) => {
            let mut router = lock(&shared.router);
            if let Some((execs, _, _)) = router.executions.get_mut(&exec.req_id) {
                execs.push(*exec.clone());
            }
            broadcast(&mut router.subscribers, GatewayEvent::Execution(exec));
        }
        Incoming::CommissionReport(comm) => {
            let mut router = lock(&shared.router);
            for (_, comms, _) in router.executions.values_mut() {
                comms.push(comm.clone());
            }
            broadcast(&mut router.subscribers, GatewayEvent::Commission(comm));
        }
        Incoming::ExecDetailsEnd { req_id } => {
            if let Some((execs, comms, tx)) = lock(&shared.router).executions.remove(&req_id) {
                let _ = tx.send(Ok((execs, comms)));
            }
        }
        Incoming::Position(pos) => {
            if let Some((list, _)) = &mut lock(&shared.router).positions {
                list.push(pos);
            }
        }
        Incoming::PositionEnd => {
            if let Some((list, tx)) = lock(&shared.router).positions.take() {
                let _ = tx.send(Ok(list));
            }
        }
        Incoming::OpenOrder(order) => {
            let mut router = lock(&shared.router);
            if let Some(tx) = router.what_if.remove(&order.order_id) {
                let _ = tx.send(Ok(order.state.clone()));
                return;
            }
            if let Some((list, _)) = &mut router.open_orders {
                if let Some(existing) = list.iter_mut().find(|item| item.order_id == order.order_id)
                {
                    *existing = (*order).clone();
                } else {
                    list.push(*order.clone());
                }
            }
            broadcast(&mut router.subscribers, GatewayEvent::OpenOrder(order));
        }
        Incoming::OpenOrderEnd => {
            if let Some((list, tx)) = lock(&shared.router).open_orders.take() {
                let _ = tx.send(Ok(list));
            }
        }
        Incoming::OrderStatus(status) => {
            let mut router = lock(&shared.router);
            broadcast(&mut router.subscribers, GatewayEvent::OrderStatus(status));
        }
        Incoming::Error(err) => {
            let mut router = lock(&shared.router);
            if router.streams.contains_key(&err.req_id) && !err.is_info() && err.code != 10167 {
                if matches!(err.code, 321 | 354 | 10168 | 10186)
                    || (err.code == 162 && err.message.to_lowercase().contains("permission"))
                {
                    router.streaming_refused = true;
                }
                router.streams.remove(&err.req_id);
            }

            let farm = err
                .message
                .rsplit_once(':')
                .map(|(_, name)| name.trim().to_ascii_lowercase());
            let us = farm.as_deref().is_none_or(|name| name.starts_with("us"));
            match err.code {
                _ if err.is_connectivity_loss() => {
                    if err.code == 1300 {
                        shared.connected.store(false, Ordering::Release);
                    }
                    router.streams.clear();
                    shared.history.clear();
                    router.backend_down = Some(err.clone());
                    fail_all_waiters(&mut router, &err);
                }
                1101 | 1102 => {
                    router.backend_down = None;
                    if err.code == 1101 {
                        router.prices.clear();
                        // Requests are one-shot. The next fetch recreates lost subscriptions.
                        router.us_history = None;
                        router.us_quotes = None;
                    }
                }
                2105 | 2106 | 2107 if us => {
                    router.us_history = Some(if err.is_hmds_broken() {
                        router.streams.clear();
                        shared.history.clear();
                        for (_, tx) in router.historical.drain() {
                            let _ = tx.send(Err(err.clone()));
                        }
                        Err(err.clone())
                    } else {
                        Ok(())
                    });
                }
                2103 | 2104 | 2108 if us => {
                    router.us_quotes = Some(if err.code == 2103 {
                        for (_, (_, tx)) in router.quotes.drain() {
                            let _ = tx.send(Err(err.clone()));
                        }
                        Err(err.clone())
                    } else {
                        Ok(())
                    });
                }
                // 10167 announces a switch to delayed quotes; ticks follow the notice.
                2103..=2108 | 10167 => return,
                _ if err.is_info() => return,
                _ => {
                    *lock(&shared.last_error) = Some(format!("{} ({})", err.message, err.code));
                    if let Some(unmatched) = route_req_error(&mut router, err) {
                        broadcast(&mut router.subscribers, GatewayEvent::Error(unmatched));
                    }
                    return;
                }
            }
            shared.farm_changed.notify_all();
            if !err.is_info() {
                broadcast(&mut router.subscribers, GatewayEvent::Error(err));
            }
        }
        Incoming::CurrentTime(_) | Incoming::Unknown(_) => {}
    }
}

/// Extracts `req_id` from a partially-decoded IBKR frame so decode errors fail the caller fast
/// instead of blocking until the request timeout expires.
fn extract_req_id(payload: &[u8]) -> Option<i32> {
    let fields = split_fields(payload).ok()?;
    let msg_id: i32 = fields.first()?.parse().ok()?;
    let req_idx = match msg_id {
        // Unversioned frames with `req_id` right after `msg_id`: CONTRACT_DATA, EXEC_DETAILS,
        // HISTORICAL_DATA, SYMBOL_SAMPLES, HISTORICAL_DATA_UPDATE.
        10 | 11 | 17 | 79 | 90 => 1,
        // Versioned frames with `req_id` at `fields[2]`.
        1 | 2 | 4 | 52 | 55 | 57 | 63 | 64 => 2,
        _ => return None,
    };
    fields.get(req_idx)?.parse().ok()
}

/// Routes a `req_id`-scoped gateway error to any matching pending waiter; returns `Some(err)` if
/// no waiter matched.
fn route_req_error(router: &mut Router, err: GatewayError) -> Option<GatewayError> {
    if router.prices.remove(&err.req_id).is_some() {
        return None;
    }
    if let Some(tx) = router.symbol_samples.remove(&err.req_id) {
        let _ = tx.send(Err(err));
        return None;
    }
    if let Some((_, tx)) = router.contract_details.remove(&err.req_id) {
        let _ = tx.send(Err(err));
        return None;
    }
    if let Some(tx) = router.historical.remove(&err.req_id) {
        let _ = tx.send(Err(err));
        return None;
    }
    if let Some((_, tx)) = router.quotes.remove(&err.req_id) {
        let _ = tx.send(Err(err));
        return None;
    }
    if let Some((_, tx)) = router.account_summary.remove(&err.req_id) {
        let _ = tx.send(Err(err));
        return None;
    }
    if let Some((_, _, tx)) = router.executions.remove(&err.req_id) {
        let _ = tx.send(Err(err));
        return None;
    }
    if let Some(tx) = router.what_if.remove(&err.req_id) {
        let _ = tx.send(Err(err));
        return None;
    }
    Some(err)
}

/// Fails every in-flight request waiter when IB Gateway reports upstream connectivity loss.
fn fail_all_waiters(router: &mut Router, err: &GatewayError) {
    for (_, tx) in router.symbol_samples.drain() {
        let _ = tx.send(Err(err.clone()));
    }
    for (_, (_, tx)) in router.contract_details.drain() {
        let _ = tx.send(Err(err.clone()));
    }
    for (_, tx) in router.historical.drain() {
        let _ = tx.send(Err(err.clone()));
    }
    for (_, (_, tx)) in router.quotes.drain() {
        let _ = tx.send(Err(err.clone()));
    }
    for (_, (_, tx)) in router.account_summary.drain() {
        let _ = tx.send(Err(err.clone()));
    }
    for (_, (_, _, tx)) in router.executions.drain() {
        let _ = tx.send(Err(err.clone()));
    }
    for (_, tx) in router.what_if.drain() {
        let _ = tx.send(Err(err.clone()));
    }
    if let Some((_, tx)) = router.open_orders.take() {
        let _ = tx.send(Err(err.clone()));
    }
    if let Some((_, tx)) = router.positions.take() {
        let _ = tx.send(Err(err.clone()));
    }
}

trait RouterAccess {
    fn shared_router(&self) -> &Mutex<Router>;
}

impl RouterAccess for SharedState {
    fn shared_router(&self) -> &Mutex<Router> {
        &self.router
    }
}

fn broadcast(subscribers: &mut Vec<Sender<GatewayEvent>>, event: GatewayEvent) {
    subscribers.retain(|tx| tx.send(event.clone()).is_ok());
}
