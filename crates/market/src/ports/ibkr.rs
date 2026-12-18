//! Port to the application's Interactive Brokers Gateway / TWS session manager.
//!
//! Only `service::net` opens TCP sockets (`layout_tests`); `degenview-market` reaches the local
//! IBKR gateway through this trait and tests run offline against [`crate::ports::fakes::FakeIbkr`].

use degenview_ibkr_wire::types::{Bar, Contract, SymbolMatch};

/// Snapshot price tuple read from IB Gateway market data ticks.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct IbkrTick {
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub last: Option<f64>,
    pub close: Option<f64>,
}

/// Failure modes returned by the IBKR market-data gateway port.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum IbkrPortError {
    NotConfigured,
    RateLimited(String),
    NoData(String),
    UnknownSymbol(String),
    Unavailable(String),
}

/// What the IBKR market venue needs from the local IB Gateway / TWS connection.
pub trait IbkrGateway: Send + Sync {
    /// Whether an IB Gateway / TWS endpoint has been configured or connected.
    fn is_configured(&self) -> bool;

    /// Calls `reqMatchingSymbols` (msg 81 -> msg 79).
    fn matching_symbols(&self, pattern: &str) -> Result<Vec<SymbolMatch>, IbkrPortError>;

    /// Calls `reqHistoricalData` (msg 20 -> msg 17).
    fn historical_bars(
        &self,
        contract: &Contract,
        end_date_time: &str,
        duration: &str,
        bar_size: &str,
        what_to_show: &str,
        use_rth: bool,
    ) -> Result<Vec<Bar>, IbkrPortError>;

    /// Calls snapshot `reqMktData` (msg 1) and gathers bid/ask/last/close ticks.
    fn snapshot_quote(&self, contract: &Contract) -> Result<IbkrTick, IbkrPortError>;
}
