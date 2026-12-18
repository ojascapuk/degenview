//! Application wiring for Interactive Brokers market data (`degenview_market::ports::ibkr::IbkrGateway`).
//!
//! Lazily connects a dedicated loopback [`IbkrClient`] when configured via a live/paper broker
//! session (`set_market_endpoint`) or `DEGENVIEW_IBKR_PORT`.

use crate::service::net::ibkr::{IbkrClient, IbkrEndpoint, IbkrNetError};
use degenview_ibkr_wire::types::{Bar, Contract, SymbolMatch};
use degenview_market::ports::ibkr::{IbkrGateway, IbkrPortError, IbkrTick};
use degenview_market_core::lock::lock;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_MARKET_CLIENT_ID: i32 = 11;

fn endpoint_slot() -> &'static Mutex<Option<IbkrEndpoint>> {
    static ENDPOINT: OnceLock<Mutex<Option<IbkrEndpoint>>> = OnceLock::new();
    ENDPOINT.get_or_init(|| Mutex::new(None))
}

/// Sets (or clears) the loopback IB Gateway endpoint used by market-data requests.
pub fn set_market_endpoint(endpoint: Option<IbkrEndpoint>) {
    *lock(endpoint_slot()) = endpoint;
}

/// Reads the explicit endpoint or `DEGENVIEW_IBKR_PORT` environment override.
pub fn configured_endpoint() -> Option<IbkrEndpoint> {
    if let Some(endpoint) = lock(endpoint_slot()).clone() {
        return Some(endpoint);
    }
    let port: u16 = std::env::var("DEGENVIEW_IBKR_PORT").ok()?.trim().parse().ok()?;
    if port == 0 {
        return None;
    }
    let host = std::env::var("DEGENVIEW_IBKR_HOST")
        .ok()
        .map(|h| h.trim().to_owned())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "127.0.0.1".to_owned());
    let client_id = std::env::var("DEGENVIEW_IBKR_CLIENT_ID")
        .ok()
        .and_then(|c| c.trim().parse().ok())
        .unwrap_or(DEFAULT_MARKET_CLIENT_ID);
    Some(IbkrEndpoint {
        host,
        port,
        client_id,
    })
}

struct Connected {
    endpoint: IbkrEndpoint,
    client: Arc<IbkrClient>,
}

/// Lazy loopback `IbkrGateway` backing `DataSource::Ibkr` charts, watchlists, and search.
#[derive(Default)]
pub struct AppIbkrGateway {
    session: Mutex<Option<Connected>>,
}

impl AppIbkrGateway {
    pub fn new() -> Self {
        Self::default()
    }

    fn client(&self) -> Result<Arc<IbkrClient>, IbkrPortError> {
        let Some(endpoint) = configured_endpoint() else {
            *lock(&self.session) = None;
            return Err(IbkrPortError::NotConfigured);
        };

        {
            let guard = lock(&self.session);
            if let Some(connected) = guard.as_ref()
                && connected.endpoint == endpoint
                && connected.client.is_connected()
            {
                return Ok(Arc::clone(&connected.client));
            }
        }

        let client =
            Arc::new(IbkrClient::connect(endpoint.clone(), CONNECT_TIMEOUT).map_err(map_err)?);
        let mut guard = lock(&self.session);
        *guard = Some(Connected {
            endpoint,
            client: Arc::clone(&client),
        });
        Ok(client)
    }

    fn drop_if_disconnected(&self, err: &IbkrNetError) {
        if matches!(err, IbkrNetError::Disconnected | IbkrNetError::Io(_)) {
            *lock(&self.session) = None;
        }
    }
}

impl IbkrGateway for AppIbkrGateway {
    fn is_configured(&self) -> bool {
        configured_endpoint().is_some()
    }

    fn matching_symbols(&self, pattern: &str) -> Result<Vec<SymbolMatch>, IbkrPortError> {
        let client = self.client()?;
        client.matching_symbols(pattern).map_err(|err| {
            self.drop_if_disconnected(&err);
            map_err(err)
        })
    }

    fn historical_bars(
        &self,
        contract: &Contract,
        end_date_time: &str,
        duration: &str,
        bar_size: &str,
        what_to_show: &str,
        use_rth: bool,
    ) -> Result<Vec<Bar>, IbkrPortError> {
        let client = self.client()?;
        client
            .historical_bars(
                contract,
                end_date_time,
                duration,
                bar_size,
                what_to_show,
                use_rth,
            )
            .map_err(|err| {
                self.drop_if_disconnected(&err);
                map_err(err)
            })
    }

    fn snapshot_quote(&self, contract: &Contract) -> Result<IbkrTick, IbkrPortError> {
        let client = self.client()?;
        client
            .snapshot_quote(contract)
            .map(|tick| IbkrTick {
                bid: tick.bid,
                ask: tick.ask,
                last: tick.last,
                close: tick.close,
            })
            .map_err(|err| {
                self.drop_if_disconnected(&err);
                map_err(err)
            })
    }
}

fn map_err(err: IbkrNetError) -> IbkrPortError {
    match err {
        IbkrNetError::PacingLimit => IbkrPortError::RateLimited(err.to_string()),
        IbkrNetError::Gateway { code, message } => match code {
            162 if message.to_ascii_lowercase().contains("no data") => {
                IbkrPortError::NoData(message)
            }
            162 | 420 => IbkrPortError::RateLimited(message),
            200 => IbkrPortError::UnknownSymbol(message),
            _ => IbkrPortError::Unavailable(format!("IBKR error {code}: {message}")),
        },
        other => IbkrPortError::Unavailable(other.to_string()),
    }
}
