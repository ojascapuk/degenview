//! Domain-neutral wire structs for TWS / IB Gateway messages.

use serde::{Deserialize, Serialize};

/// An IBKR contract specification.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Contract {
    pub con_id: i64,
    pub symbol: String,
    pub sec_type: String,
    pub last_trade_date: String,
    pub strike: Option<f64>,
    pub right: String,
    pub multiplier: String,
    pub exchange: String,
    pub primary_exchange: String,
    pub currency: String,
    pub local_symbol: String,
    pub trading_class: String,
}

impl Contract {
    /// Standard US equity / ETF contract routed via `SMART` in `USD`.
    pub fn us_stock(symbol: &str) -> Self {
        Self {
            symbol: symbol.to_uppercase(),
            sec_type: "STK".to_owned(),
            exchange: "SMART".to_owned(),
            currency: "USD".to_owned(),
            ..Self::default()
        }
    }

    /// Cash forex pair (e.g. `EUR` / `USD` on `IDEALPRO`).
    pub fn forex(base: &str, quote: &str) -> Self {
        Self {
            symbol: base.to_uppercase(),
            sec_type: "CASH".to_owned(),
            exchange: "IDEALPRO".to_owned(),
            currency: quote.to_uppercase(),
            ..Self::default()
        }
    }
}

/// One OHLCV historical or live bar returned by IB Gateway.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Bar {
    pub time_ms: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub volume: f64,
}

/// A symbol search hit returned by `SYMBOL_SAMPLES` (msg 79).
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SymbolMatch {
    pub con_id: i64,
    pub symbol: String,
    pub sec_type: String,
    pub primary_exchange: String,
    pub currency: String,
    pub description: String,
    pub derivative_sec_types: Vec<String>,
}

/// Contract metadata returned by `CONTRACT_DETAILS` (msg 10).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ContractDetailsInfo {
    pub contract: Contract,
    pub market_name: String,
    pub min_tick: f64,
    pub long_name: String,
    pub time_zone_id: String,
    pub trading_hours: String,
    pub liquid_hours: String,
}

/// Parameters for `place_order` (`what_if = true` previews margin/commissions without placing).
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct OrderRequest {
    pub action: String,
    pub order_type: String,
    pub total_quantity: String,
    pub lmt_price: Option<String>,
    pub aux_price: Option<String>,
    pub tif: String,
    pub account: String,
    pub order_ref: String,
    pub what_if: bool,
    pub transmit: bool,
    pub outside_rth: bool,
}

/// Margin, commission, and status metadata attached to `OpenOrderMsg`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OrderStateInfo {
    pub status: String,
    pub init_margin_change: Option<String>,
    pub maint_margin_change: Option<String>,
    pub equity_with_loan_after: Option<String>,
    pub commission: Option<f64>,
    pub min_commission: Option<f64>,
    pub max_commission: Option<f64>,
    pub commission_currency: String,
    pub warning_text: String,
}

/// Decoded `OPEN_ORDER` (msg 5) payload.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OpenOrderMsg {
    pub order_id: i32,
    pub perm_id: i64,
    pub client_id: i32,
    pub contract: Contract,
    pub action: String,
    pub total_quantity: String,
    pub order_type: String,
    pub lmt_price: Option<String>,
    pub aux_price: Option<String>,
    pub tif: String,
    pub account: String,
    pub order_ref: String,
    pub what_if: bool,
    pub state: OrderStateInfo,
}

/// Decoded `ORDER_STATUS` (msg 3) payload.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct OrderStatusMsg {
    pub order_id: i32,
    pub status: String,
    pub filled: String,
    pub remaining: String,
    pub avg_fill_price: f64,
    pub perm_id: i64,
    pub last_fill_price: f64,
    pub client_id: i32,
    pub why_held: String,
}

/// Decoded `EXEC_DETAILS` (msg 11) payload.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ExecutionMsg {
    pub req_id: i32,
    pub order_id: i32,
    pub exec_id: String,
    pub time: String,
    pub account: String,
    pub exchange: String,
    pub side: String,
    pub shares: String,
    pub price: f64,
    pub perm_id: i64,
    pub client_id: i32,
    pub order_ref: String,
    pub contract: Contract,
}

/// Decoded `COMMISSION_REPORT` (msg 59) payload.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CommissionMsg {
    pub exec_id: String,
    pub commission: f64,
    pub currency: String,
    pub realized_pnl: Option<f64>,
}

/// Decoded `POSITION` (msg 61) payload.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PositionMsg {
    pub account: String,
    pub contract: Contract,
    pub position: String,
    pub avg_cost: f64,
}

/// Decoded `ACCOUNT_SUMMARY` (msg 63) payload.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct AccountSummaryMsg {
    pub req_id: i32,
    pub account: String,
    pub tag: String,
    pub value: String,
    pub currency: String,
}

/// Error or informational notice emitted by IB Gateway (`ERROR` msg 4).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GatewayError {
    pub req_id: i32,
    pub code: i32,
    pub message: String,
}

impl GatewayError {
    /// Informational market-data / HMDS farm status notices (not failures).
    pub fn is_info(&self) -> bool {
        matches!(self.code, 2104 | 2106 | 2107 | 2108 | 2119 | 2158)
    }

    /// TWS / IB Gateway lost connectivity to IBKR servers (`1100` / `1300`).
    pub fn is_connectivity_loss(&self) -> bool {
        matches!(self.code, 1100 | 1300)
    }

    /// Historical Market Data Service (HMDS) farm connection is broken (`2105`).
    pub fn is_hmds_broken(&self) -> bool {
        self.code == 2105
    }

    /// Historical data pacing violation (code 162).
    pub fn is_pacing(&self) -> bool {
        self.code == 162 && self.message.to_lowercase().contains("pacing")
    }

    /// Unknown security / order not found (codes 200, 10147).
    pub fn is_not_found(&self) -> bool {
        matches!(self.code, 200 | 10147)
    }

    /// IB Gateway / TWS is configured with "Read-Only API" enabled.
    pub fn is_read_only(&self) -> bool {
        self.code == 321 && self.message.to_lowercase().contains("read-only")
    }
}

/// Parses an IBKR bar timestamp into Unix epoch milliseconds (UTC).
///
/// Supports:
/// - Unix epoch seconds (`"1734500000"`, returned by `formatDate = 2` for intraday bars)
/// - `"YYYYMMDD"` (returned for daily/weekly/monthly bars; mapped to UTC midnight)
/// - `"YYYYMMDD-HH:MM:SS"` or `"YYYYMMDD  HH:MM:SS"` (with optional trailing timezone token)
pub fn parse_ibkr_timestamp_ms(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if trimmed.bytes().all(|b| b.is_ascii_digit()) {
        if trimmed.len() == 8 {
            return parse_yyyymmdd_ms(trimmed);
        }
        let secs: i64 = trimmed.parse().ok()?;
        return secs.checked_mul(1_000);
    }
    let (date_part, rest) = if let Some(pair) = trimmed.split_once('-') {
        pair
    } else {
        let mut parts = trimmed.split_whitespace();
        let date = parts.next()?;
        let time = parts.next()?;
        return parse_date_and_hms(date, time);
    };
    let hms_part = rest.split_whitespace().next()?;
    parse_date_and_hms(date_part, hms_part)
}

fn parse_yyyymmdd_ms(date: &str) -> Option<i64> {
    if date.len() != 8 || !date.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let year: i64 = date[0..4].parse().ok()?;
    let month: i64 = date[4..6].parse().ok()?;
    let day: i64 = date[6..8].parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    days.checked_mul(86_400_000)
}

fn parse_date_and_hms(date: &str, hms: &str) -> Option<i64> {
    let base_ms = parse_yyyymmdd_ms(date)?;
    let mut parts = hms.split(':');
    let hour: i64 = parts.next()?.parse().ok()?;
    let min: i64 = parts.next()?.parse().ok()?;
    let sec: i64 = parts.next()?.parse().ok()?;
    if !(0..24).contains(&hour) || !(0..60).contains(&min) || !(0..60).contains(&sec) {
        return None;
    }
    Some(base_ms + ((hour * 3_600) + (min * 60) + sec) * 1_000)
}

/// Howard Hinnant's civil-from-days inverse: days since 1970-01-01.
const fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let y = year - if month <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let m = month + if month > 2 { -3 } else { 9 };
    let doy = (153 * m + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}
