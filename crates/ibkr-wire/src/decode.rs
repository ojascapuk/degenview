//! Incoming TWS / IB Gateway wire message decoders (server versions 176..=187).

use crate::WireError;
use crate::frame::{MIN_SERVER_VERSION, split_fields};
use crate::types::{
    AccountSummaryMsg, Bar, CommissionMsg, Contract, ContractDetailsInfo, ExecutionMsg,
    GatewayError, OpenOrderMsg, OrderStateInfo, OrderStatusMsg, PositionMsg, SymbolMatch,
    parse_ibkr_timestamp_ms,
};

/// Server handshake response read immediately after sending `API\0` + version range.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServerHandshake {
    pub server_version: i32,
    pub connection_time: String,
}

/// Decoded incoming message from IB Gateway / TWS.
#[derive(Clone, Debug, PartialEq)]
pub enum Incoming {
    LastTimestamp {
        req_id: i32,
        ms: i64,
    },
    TickPrice {
        req_id: i32,
        tick_type: i32,
        price: f64,
    },
    TickSize {
        req_id: i32,
        tick_type: i32,
        size: String,
    },
    TickSnapshotEnd {
        req_id: i32,
    },
    OrderStatus(OrderStatusMsg),
    Error(GatewayError),
    OpenOrder(Box<OpenOrderMsg>),
    OpenOrderEnd,
    NextValidId(i32),
    ContractDetails {
        req_id: i32,
        details: Box<ContractDetailsInfo>,
    },
    ContractDetailsEnd {
        req_id: i32,
    },
    ExecDetails(Box<ExecutionMsg>),
    ExecDetailsEnd {
        req_id: i32,
    },
    CommissionReport(CommissionMsg),
    ManagedAccounts(Vec<String>),
    HistoricalData {
        req_id: i32,
        bars: Vec<Bar>,
    },
    HistoricalDataUpdate {
        req_id: i32,
        bar: Bar,
    },
    CurrentTime(i64),
    Position(PositionMsg),
    PositionEnd,
    AccountSummary(AccountSummaryMsg),
    AccountSummaryEnd {
        req_id: i32,
    },
    SymbolSamples {
        req_id: i32,
        matches: Vec<SymbolMatch>,
    },
    Unknown(i32),
}

/// Decodes the initial handshake response payload (`<server_version>\0<connection_time>\0`).
pub fn decode_handshake(payload: &[u8]) -> Result<ServerHandshake, WireError> {
    let fields = split_fields(payload)?;
    let mut cursor = Cursor::new("handshake", &fields);
    let server_version = cursor.i32("server_version")?;
    if server_version < MIN_SERVER_VERSION {
        return Err(WireError::UnsupportedServerVersion(
            server_version,
            MIN_SERVER_VERSION,
        ));
    }
    let connection_time = cursor.string();
    Ok(ServerHandshake {
        server_version,
        connection_time,
    })
}

/// Decodes one incoming message frame payload.
pub fn decode_message(payload: &[u8]) -> Result<Incoming, WireError> {
    let fields = split_fields(payload)?;
    let mut c = Cursor::new("message", &fields);
    let msg_id = c.i32("msg_id")?;
    match msg_id {
        1 => decode_tick_price(&mut c),
        2 => decode_tick_size(&mut c),
        3 => decode_order_status(&mut c),
        4 => decode_error(&mut c),
        5 => decode_open_order(&mut c),
        9 => {
            let _version = c.i32("next_valid_id.version")?;
            Ok(Incoming::NextValidId(c.i32("next_valid_id.order_id")?))
        }
        10 => decode_contract_details(&mut c),
        11 => decode_exec_details(&mut c),
        15 => {
            let _version = c.i32("managed_accounts.version")?;
            let raw = c.string();
            let accounts = raw
                .split(',')
                .map(str::trim)
                .filter(|acct| !acct.is_empty())
                .map(str::to_owned)
                .collect();
            Ok(Incoming::ManagedAccounts(accounts))
        }
        17 => decode_historical_data(&mut c),
        46 => {
            let _version = c.i32("tick_string.version")?;
            let req_id = c.i32("tick_string.req_id")?;
            let kind = c.i32("tick_string.kind")?;
            if matches!(kind, 45 | 88)
                && let Ok(seconds) = c.string().parse::<i64>()
                && seconds > 0
                && let Some(ms) = seconds.checked_mul(1000)
            {
                return Ok(Incoming::LastTimestamp { req_id, ms });
            }
            Ok(Incoming::Unknown(msg_id))
        }
        49 => {
            let _version = c.i32("current_time.version")?;
            Ok(Incoming::CurrentTime(c.i64("current_time.epoch")?))
        }
        52 => {
            let _version = c.i32("contract_details_end.version")?;
            Ok(Incoming::ContractDetailsEnd {
                req_id: c.i32("contract_details_end.req_id")?,
            })
        }
        53 => Ok(Incoming::OpenOrderEnd),
        55 => {
            let _version = c.i32("exec_details_end.version")?;
            Ok(Incoming::ExecDetailsEnd {
                req_id: c.i32("exec_details_end.req_id")?,
            })
        }
        57 => {
            let _version = c.i32("tick_snapshot_end.version")?;
            Ok(Incoming::TickSnapshotEnd {
                req_id: c.i32("tick_snapshot_end.req_id")?,
            })
        }
        59 => decode_commission_report(&mut c),
        61 => decode_position(&mut c),
        62 => Ok(Incoming::PositionEnd),
        63 => decode_account_summary(&mut c),
        64 => {
            let _version = c.i32("account_summary_end.version")?;
            Ok(Incoming::AccountSummaryEnd {
                req_id: c.i32("account_summary_end.req_id")?,
            })
        }
        79 => decode_symbol_samples(&mut c),
        90 => decode_historical_data_update(&mut c),
        other => Ok(Incoming::Unknown(other)),
    }
}

fn decode_tick_price(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let _version = c.i32("tick_price.version")?;
    let req_id = c.i32("tick_price.req_id")?;
    let tick_type = c.i32("tick_price.tick_type")?;
    let price = c.f64_or_zero("tick_price.price")?;
    Ok(Incoming::TickPrice {
        req_id,
        tick_type,
        price,
    })
}

fn decode_tick_size(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let _version = c.i32("tick_size.version")?;
    let req_id = c.i32("tick_size.req_id")?;
    let tick_type = c.i32("tick_size.tick_type")?;
    let size = c.string();
    Ok(Incoming::TickSize {
        req_id,
        tick_type,
        size,
    })
}

fn decode_order_status(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    // In v100+ TWS omits the version field on ORDER_STATUS.
    let order_id = c.i32("order_status.order_id")?;
    let status = c.string();
    let filled = c.string();
    let remaining = c.string();
    let avg_fill_price = c.f64_or_zero("order_status.avg_fill_price")?;
    let perm_id = c.i64_or_zero();
    let _parent_id = c.i32_or_zero();
    let last_fill_price = c.f64_or_zero("order_status.last_fill_price")?;
    let client_id = c.i32_or_zero();
    let why_held = c.string();
    Ok(Incoming::OrderStatus(OrderStatusMsg {
        order_id,
        status,
        filled,
        remaining,
        avg_fill_price,
        perm_id,
        last_fill_price,
        client_id,
        why_held,
    }))
}

fn decode_error(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let _version = c.i32("error.version")?;
    let req_id = c.i32("error.req_id")?;
    let code = c.i32("error.code")?;
    let message = c.string();
    Ok(Incoming::Error(GatewayError {
        req_id,
        code,
        message,
    }))
}

fn decode_open_order(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let order_id = c.i32("open_order.order_id")?;
    let contract = c.contract()?;
    let action = c.string();
    let total_quantity = c.string();
    let order_type = c.string();
    let lmt_price = c.opt_nonempty();
    let aux_price = c.opt_nonempty();
    let tif = c.string();
    let _oca_group = c.string();
    let account = c.string();
    let _open_close = c.string();
    let _origin = c.string();
    let order_ref = c.string();
    let client_id = c.i32_or_zero();
    let perm_id = c.i64_or_zero();
    let _outside_rth = c.string();
    let _hidden = c.string();
    let _discretionary_amt = c.string();
    let _good_after_time = c.string();
    let _shares_allocation = c.string();
    let _fa_group = c.string();
    let _fa_method = c.string();
    let _fa_percentage = c.string();
    let _model_code = c.string();
    let _good_till_date = c.string();
    let what_if = c.bool_flag();
    let state = OrderStateInfo {
        status: c.string(),
        init_margin_change: c.opt_nonempty(),
        maint_margin_change: c.opt_nonempty(),
        equity_with_loan_after: c.opt_nonempty(),
        commission: c.opt_f64(),
        min_commission: c.opt_f64(),
        max_commission: c.opt_f64(),
        commission_currency: c.string(),
        warning_text: c.string(),
    };
    Ok(Incoming::OpenOrder(Box::new(OpenOrderMsg {
        order_id,
        perm_id,
        client_id,
        contract,
        action,
        total_quantity,
        order_type,
        lmt_price,
        aux_price,
        tif,
        account,
        order_ref,
        what_if,
        state,
    })))
}

fn decode_contract_details(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let req_id = c.i32("contract_details.req_id")?;
    let symbol = c.string();
    let sec_type = c.string();
    let last_trade_date = c.string();
    let strike = c.opt_f64();
    let right = c.string();
    let exchange = c.string();
    let currency = c.string();
    let local_symbol = c.string();
    let market_name = c.string();
    let trading_class = c.string();
    let con_id = c.i64_or_zero();
    let min_tick = c.f64_or_zero("contract_details.min_tick")?;
    let multiplier = c.string();
    let _order_types = c.string();
    let _valid_exchanges = c.string();
    let _price_magnifier = c.string();
    let _under_con_id = c.string();
    let long_name = c.string();
    let primary_exchange = c.string();
    let _contract_month = c.string();
    let _industry = c.string();
    let _category = c.string();
    let _subcategory = c.string();
    let time_zone_id = c.string();
    let trading_hours = c.string();
    let liquid_hours = c.string();
    Ok(Incoming::ContractDetails {
        req_id,
        details: Box::new(ContractDetailsInfo {
            contract: Contract {
                con_id,
                symbol,
                sec_type,
                last_trade_date,
                strike,
                right,
                multiplier,
                exchange,
                primary_exchange,
                currency,
                local_symbol,
                trading_class,
            },
            market_name,
            min_tick,
            long_name,
            time_zone_id,
            trading_hours,
            liquid_hours,
        }),
    })
}

fn decode_exec_details(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let req_id = c.i32("exec_details.req_id")?;
    let order_id = c.i32("exec_details.order_id")?;
    let contract = c.contract()?;
    let exec_id = c.string();
    let time = c.string();
    let account = c.string();
    let exchange = c.string();
    let side = c.string();
    let shares = c.string();
    let price = c.f64_or_zero("exec_details.price")?;
    let perm_id = c.i64_or_zero();
    let client_id = c.i32_or_zero();
    let _liquidation = c.string();
    let _cum_qty = c.string();
    let _avg_price = c.string();
    let order_ref = c.string();
    Ok(Incoming::ExecDetails(Box::new(ExecutionMsg {
        req_id,
        order_id,
        exec_id,
        time,
        account,
        exchange,
        side,
        shares,
        price,
        perm_id,
        client_id,
        order_ref,
        contract,
    })))
}

fn decode_commission_report(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let _version = c.i32("commission_report.version")?;
    let exec_id = c.string();
    let commission = c.f64_or_zero("commission_report.commission")?;
    let currency = c.string();
    let realized_pnl = c.opt_f64();
    Ok(Incoming::CommissionReport(CommissionMsg {
        exec_id,
        commission,
        currency,
        realized_pnl,
    }))
}

fn decode_historical_data(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let req_id = c.i32("historical_data.req_id")?;
    let _start_date = c.string();
    let _end_date = c.string();
    let count = c.usize("historical_data.count")?;
    let mut bars = Vec::with_capacity(count.min(20_000));
    for _ in 0..count {
        let raw_date = c.string();
        let time_ms = parse_ibkr_timestamp_ms(&raw_date).ok_or_else(|| WireError::Malformed {
            context: "historical_data.bar.date",
            detail: format!("unparseable timestamp {raw_date:?}"),
        })?;
        let open = c.f64("historical_data.bar.open")?;
        let high = c.f64("historical_data.bar.high")?;
        let low = c.f64("historical_data.bar.low")?;
        let close = c.f64("historical_data.bar.close")?;
        let volume = c.f64_or_zero("historical_data.bar.volume")?;
        let _wap = c.string();
        let _bar_count = c.string();
        bars.push(Bar {
            time_ms,
            open,
            high,
            low,
            close,
            volume,
        });
    }
    Ok(Incoming::HistoricalData { req_id, bars })
}

fn decode_historical_data_update(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let req_id = c.i32("historical_update.req_id")?;
    let _bar_count = c.string();
    let raw_date = c.string();
    let time_ms = parse_ibkr_timestamp_ms(&raw_date).ok_or_else(|| WireError::Malformed {
        context: "historical_update.date",
        detail: format!("unparseable timestamp {raw_date:?}"),
    })?;
    let open = c.f64("historical_update.open")?;
    let high = c.f64("historical_update.high")?;
    let low = c.f64("historical_update.low")?;
    let close = c.f64("historical_update.close")?;
    let volume = c.f64_or_zero("historical_update.volume")?;
    let _wap = c.string();
    Ok(Incoming::HistoricalDataUpdate {
        req_id,
        bar: Bar {
            time_ms,
            open,
            high,
            low,
            close,
            volume,
        },
    })
}

fn decode_position(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let _version = c.i32("position.version")?;
    let account = c.string();
    let contract = c.contract()?;
    let position = c.string();
    let avg_cost = c.f64_or_zero("position.avg_cost")?;
    Ok(Incoming::Position(PositionMsg {
        account,
        contract,
        position,
        avg_cost,
    }))
}

fn decode_account_summary(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let _version = c.i32("account_summary.version")?;
    let req_id = c.i32("account_summary.req_id")?;
    let account = c.string();
    let tag = c.string();
    let value = c.string();
    let currency = c.string();
    Ok(Incoming::AccountSummary(AccountSummaryMsg {
        req_id,
        account,
        tag,
        value,
        currency,
    }))
}

fn decode_symbol_samples(c: &mut Cursor<'_>) -> Result<Incoming, WireError> {
    let req_id = c.i32("symbol_samples.req_id")?;
    let count = c.usize("symbol_samples.count")?;
    let mut matches = Vec::with_capacity(count.min(256));
    for _ in 0..count {
        let con_id = c.i64_or_zero();
        let symbol = c.string();
        let sec_type = c.string();
        let primary_exchange = c.string();
        let currency = c.string();
        let deriv_count = c.usize_or_zero();
        let mut derivative_sec_types = Vec::with_capacity(deriv_count.min(32));
        for _ in 0..deriv_count {
            derivative_sec_types.push(c.string());
        }
        let description = c.string();
        let _issuer_id = c.string();
        matches.push(SymbolMatch {
            con_id,
            symbol,
            sec_type,
            primary_exchange,
            currency,
            description,
            derivative_sec_types,
        });
    }
    Ok(Incoming::SymbolSamples { req_id, matches })
}

struct Cursor<'a> {
    context: &'static str,
    fields: &'a [&'a str],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(context: &'static str, fields: &'a [&'a str]) -> Self {
        Self {
            context,
            fields,
            pos: 0,
        }
    }

    fn next(&mut self) -> Option<&'a str> {
        let value = self.fields.get(self.pos).copied()?;
        self.pos += 1;
        Some(value)
    }

    fn string(&mut self) -> String {
        self.next().unwrap_or_default().to_owned()
    }

    fn opt_nonempty(&mut self) -> Option<String> {
        let raw = self.next()?;
        let trimmed = raw.trim();
        if trimmed.is_empty() || is_ibkr_unset_sentinel(trimmed) {
            None
        } else {
            Some(trimmed.to_owned())
        }
    }

    fn bool_flag(&mut self) -> bool {
        matches!(self.next(), Some("1" | "true" | "TRUE"))
    }

    fn i32(&mut self, field: &'static str) -> Result<i32, WireError> {
        let raw = self.next().ok_or_else(|| WireError::Malformed {
            context: self.context,
            detail: format!("missing field {field}"),
        })?;
        raw.parse().map_err(|_| WireError::Malformed {
            context: self.context,
            detail: format!("invalid i32 for {field}: {raw:?}"),
        })
    }

    fn i32_or_zero(&mut self) -> i32 {
        self.next().and_then(|s| s.parse().ok()).unwrap_or(0)
    }

    fn i64(&mut self, field: &'static str) -> Result<i64, WireError> {
        let raw = self.next().ok_or_else(|| WireError::Malformed {
            context: self.context,
            detail: format!("missing field {field}"),
        })?;
        raw.parse().map_err(|_| WireError::Malformed {
            context: self.context,
            detail: format!("invalid i64 for {field}: {raw:?}"),
        })
    }

    fn i64_or_zero(&mut self) -> i64 {
        self.next().and_then(|s| s.parse().ok()).unwrap_or(0)
    }

    fn usize(&mut self, field: &'static str) -> Result<usize, WireError> {
        let raw = self.next().ok_or_else(|| WireError::Malformed {
            context: self.context,
            detail: format!("missing field {field}"),
        })?;
        raw.parse().map_err(|_| WireError::Malformed {
            context: self.context,
            detail: format!("invalid usize for {field}: {raw:?}"),
        })
    }

    fn usize_or_zero(&mut self) -> usize {
        self.next().and_then(|s| s.parse().ok()).unwrap_or(0)
    }

    fn f64(&mut self, field: &'static str) -> Result<f64, WireError> {
        let raw = self.next().ok_or_else(|| WireError::Malformed {
            context: self.context,
            detail: format!("missing field {field}"),
        })?;
        raw.parse().map_err(|_| WireError::Malformed {
            context: self.context,
            detail: format!("invalid f64 for {field}: {raw:?}"),
        })
    }

    fn f64_or_zero(&mut self, field: &'static str) -> Result<f64, WireError> {
        match self.next() {
            None | Some("") => Ok(0.0),
            Some(raw) if is_ibkr_unset_sentinel(raw) => Ok(0.0),
            Some(raw) => raw.parse().map_err(|_| WireError::Malformed {
                context: self.context,
                detail: format!("invalid f64 for {field}: {raw:?}"),
            }),
        }
    }

    fn opt_f64(&mut self) -> Option<f64> {
        let raw = self.next()?.trim();
        if raw.is_empty() || is_ibkr_unset_sentinel(raw) {
            return None;
        }
        raw.parse::<f64>().ok().filter(|v| v.is_finite())
    }

    fn contract(&mut self) -> Result<Contract, WireError> {
        Ok(Contract {
            con_id: self.i64_or_zero(),
            symbol: self.string(),
            sec_type: self.string(),
            last_trade_date: self.string(),
            strike: self.opt_f64(),
            right: self.string(),
            multiplier: self.string(),
            exchange: self.string(),
            primary_exchange: String::new(),
            currency: self.string(),
            local_symbol: self.string(),
            trading_class: self.string(),
        })
    }
}

/// IBKR encodes unset floating-point fields as `f64::MAX` (`1.7976931348623157E308`) or `i32::MAX`.
fn is_ibkr_unset_sentinel(raw: &str) -> bool {
    raw.starts_with("1.7976931348623157E308") || raw == "2147483647" || raw == "9223372036854775807"
}
