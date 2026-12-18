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
    Permission,
    Connection(u16),
    HistoryTimeout(u64),
    HistoryOffline,
    HistoryBusy,
    Transient(String),
    Malformed(String),
    Refused(String),
    RateLimited(String),
    NoData(String),
    UnknownSymbol(String),
    Unavailable(String),
}

#[derive(Clone, Copy, Debug, serde::Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum HistoryPrices {
    Trades,
    Midpoint,
    Bid,
    Ask,
}

impl HistoryPrices {
    pub fn wire_name(self) -> &'static str {
        match self {
            Self::Trades => "TRADES",
            Self::Midpoint => "MIDPOINT",
            Self::Bid => "BID",
            Self::Ask => "ASK",
        }
    }
}

/// Limits for one history page and for a complete multi-page read.
#[derive(Clone, Copy, Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoryPolicy {
    pub minute_days: i64,
    pub short_days: i64,
    pub five_minute_days: i64,
    pub quarter_hour_days: i64,
    pub half_hour_days: i64,
    pub hour_days: i64,
    pub day_years: i64,
    pub week_years: i64,
    pub month_years: i64,
    pub regular_hours: bool,
    pub what_to_show: HistoryPrices,
    pub retries: usize,
    pub max_pages: usize,
}

impl HistoryPolicy {
    pub fn valid(self) -> bool {
        [
            self.minute_days,
            self.short_days,
            self.five_minute_days,
            self.quarter_hour_days,
            self.half_hour_days,
            self.hour_days,
        ]
        .iter()
        .all(|days| (1..=30).contains(days))
            && [self.day_years, self.week_years, self.month_years]
                .iter()
                .all(|years| (1..=10).contains(years))
            && self.retries <= 3
            && (1..=1000).contains(&self.max_pages)
    }
}

/// What the IBKR market venue needs from the local IB Gateway / TWS connection.
pub trait IbkrGateway: Send + Sync {
    /// Whether an IB Gateway / TWS endpoint has been configured or connected.
    fn is_configured(&self) -> bool;

    /// Calls `reqMatchingSymbols` (msg 81 -> msg 79).
    fn matching_symbols(&self, pattern: &str) -> Result<Vec<SymbolMatch>, IbkrPortError>;

    fn history_policy(&self) -> Result<HistoryPolicy, IbkrPortError>;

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
