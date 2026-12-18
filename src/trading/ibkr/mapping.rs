//! Translations between `degenview_brokers` types and `degenview_ibkr_wire` structs.

use crate::service::net::ibkr::IbkrNetError;
use degenview_brokers::error::{BrokerError, ErrorKind, Result};
use degenview_brokers::model::orders::{OrderChange, OrderPreview, Problem};
use degenview_brokers::model::types::{
    AccountId, Balance, ClientOrderId, LiveFill, LiveOrder, OrderDraft, OrderId, OrderKind,
    OrderSize, OrderStatus, OrderType, ProductId, ProductSpec, Quote, Restrictions, Side,
    StopDirection, TimeInForce,
};
use degenview_brokers::{AccountKind, AccountRef, Decimal};
use degenview_ibkr_wire::types::{
    CommissionMsg, ContractDetailsInfo, ExecutionMsg, OpenOrderMsg, OrderRequest, OrderStateInfo,
    PositionMsg,
};
use std::collections::HashMap;
use std::str::FromStr;

/// Normalizes a US equity/ETF ticker symbol accepted by IBKR `SMART`.
pub fn symbol_of(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 12 {
        return None;
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-')
    {
        return None;
    }
    if !trimmed.bytes().any(|b| b.is_ascii_alphabetic()) {
        return None;
    }
    Some(trimmed.to_ascii_uppercase())
}

pub fn parse_decimal(raw: &str) -> Option<Decimal> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    Decimal::from_str(trimmed).ok().map(|d| d.normalize())
}

pub fn decimal_from_f64(value: f64) -> Option<Decimal> {
    if !value.is_finite() {
        return None;
    }
    Decimal::try_from(value).ok().map(|d| d.normalize())
}

fn retry_after_ms() -> Option<u64> {
    crate::service::net::ibkr::IbkrConfig::get()
        .ok()
        .map(|cfg| cfg.retry_after_secs * 1000)
}

pub fn map_net_error(err: IbkrNetError) -> BrokerError {
    match err {
        IbkrNetError::NonLoopbackHost(host) => BrokerError::new(
            ErrorKind::Invalid,
            format!("Only loopback addresses (127.0.0.1 / localhost) are allowed, not {host}."),
        ),
        IbkrNetError::PacingLimit => BrokerError::new(
            ErrorKind::RateLimited {
                retry_after_ms: retry_after_ms(),
            },
            "IB Gateway pacing limit reached; wait briefly and retry.",
        ),
        IbkrNetError::Timeout(what) => BrokerError::new(
            ErrorKind::Transient,
            format!("IB Gateway timed out waiting for {what}."),
        ),
        IbkrNetError::Disconnected => BrokerError::new(
            ErrorKind::Transient,
            "IB Gateway socket disconnected.",
        ),
        IbkrNetError::Io(e) => BrokerError::new(
            ErrorKind::Transient,
            format!("Could not reach IB Gateway: {e}"),
        ),
        IbkrNetError::Wire(e) => BrokerError::new(ErrorKind::Invalid, e.to_string()),
        IbkrNetError::Gateway { code, message } => map_gateway_code(code, message),
    }
}

fn map_gateway_code(code: i32, message: String) -> BrokerError {
    let kind = match code {
        162 if message.to_ascii_lowercase().contains("permission") => ErrorKind::Permission,
        162 if !message.to_ascii_lowercase().contains("pacing") => ErrorKind::Rejected,
        162 | 420 => ErrorKind::RateLimited {
            retry_after_ms: retry_after_ms(),
        },
        200 | 321 => ErrorKind::Invalid,
        201 | 202 | 203 | 399 | 10147 => ErrorKind::Rejected,
        135 | 136 => ErrorKind::NotFound,
        1100 | 1101 | 1102 | 2103..=2108 | 2110 => ErrorKind::Transient,
        354 | 10197 => ErrorKind::Permission,
        _ => ErrorKind::Rejected,
    };
    BrokerError::new(kind, message.clone())
        .with_code(code.to_string())
        .with_detail(message)
}

pub fn accounts_from_list(accounts: Vec<String>, live: bool) -> Vec<AccountRef> {
    let kind = if live {
        AccountKind::Margin
    } else {
        AccountKind::Spot
    };
    accounts
        .into_iter()
        .filter(|id| !id.trim().is_empty())
        .map(|id| AccountRef {
            id: AccountId::new(id.trim()),
            label: if live {
                format!("IBKR Live ({})", id.trim())
            } else {
                format!("IBKR Paper ({})", id.trim())
            },
            kind,
        })
        .collect()
}

pub fn spec_from_details(id: &ProductId, details: &ContractDetailsInfo, now_ms: i64) -> ProductSpec {
    let price_increment = decimal_from_f64(details.min_tick)
        .filter(|tick| *tick > Decimal::ZERO)
        .unwrap_or_else(|| Decimal::new(1, 2));
    let display_name = if details.long_name.trim().is_empty() {
        id.as_str().to_owned()
    } else {
        details.long_name.trim().to_owned()
    };
    ProductSpec {
        id: id.clone(),
        base: id.as_str().to_owned(),
        quote: if details.contract.currency.is_empty() {
            "USD".to_owned()
        } else {
            details.contract.currency.clone()
        },
        display_name,
        price_increment,
        base_increment: Decimal::ONE,
        quote_increment: Decimal::new(1, 2),
        base_min: Decimal::ONE,
        base_max: None,
        quote_min: Decimal::ONE,
        quote_max: None,
        restrictions: Restrictions::default(),
        fetched_ms: now_ms,
    }
}

pub fn quote_from_tick(
    bid: Option<f64>,
    ask: Option<f64>,
    last: Option<f64>,
    time_ms: i64,
) -> Option<Quote> {
    let pos = |v: Option<f64>| v.and_then(decimal_from_f64).filter(|d| *d > Decimal::ZERO);
    let bid = pos(bid);
    let ask = pos(ask);
    let last = pos(last);
    if bid.is_none() && ask.is_none() && last.is_none() {
        return None;
    }
    Some(Quote {
        bid,
        ask,
        last,
        time_ms,
    })
}

pub fn tif_to_ibkr(tif: TimeInForce) -> Result<&'static str> {
    match tif {
        TimeInForce::Day => Ok("DAY"),
        TimeInForce::GoodTilCancelled => Ok("GTC"),
        TimeInForce::ImmediateOrCancel => Ok("IOC"),
        TimeInForce::FillOrKill => Ok("FOK"),
        TimeInForce::GoodTilDate(_) => Err(BrokerError::unsupported(
            "IBKR adapter supports Day, GTC, IOC and FOK orders.",
        )),
    }
}

pub fn tif_from_ibkr(raw: &str) -> Option<TimeInForce> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "DAY" => Some(TimeInForce::Day),
        "GTC" => Some(TimeInForce::GoodTilCancelled),
        "IOC" => Some(TimeInForce::ImmediateOrCancel),
        "FOK" => Some(TimeInForce::FillOrKill),
        _ => None,
    }
}

pub fn order_request_from_draft(
    draft: &OrderDraft,
    account: &str,
    client_id: Option<&ClientOrderId>,
    what_if: bool,
) -> Result<OrderRequest> {
    let action = match draft.side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
    .to_owned();
    let order_ref = client_id
        .map(|id| id.as_str().to_owned())
        .unwrap_or_default();

    let (order_type, total_quantity, lmt_price, aux_price, tif) = match &draft.kind {
        OrderKind::Market {
            size: OrderSize::Base(qty),
        } => ("MKT", qty.normalize().to_string(), None, None, "DAY"),
        OrderKind::Market {
            size: OrderSize::Quote(_),
        } => {
            return Err(BrokerError::unsupported(
                "Interactive Brokers accepts share quantities, not dollar amounts, for market orders.",
            ));
        }
        OrderKind::Limit {
            base_size,
            price,
            tif,
            ..
        } => (
            "LMT",
            base_size.normalize().to_string(),
            Some(price.normalize().to_string()),
            None,
            tif_to_ibkr(*tif)?,
        ),
        OrderKind::StopLimit {
            base_size,
            stop_price,
            limit_price,
            tif,
            ..
        } => (
            "STP LMT",
            base_size.normalize().to_string(),
            Some(limit_price.normalize().to_string()),
            Some(stop_price.normalize().to_string()),
            tif_to_ibkr(*tif)?,
        ),
    };

    Ok(OrderRequest {
        action,
        order_type: order_type.to_owned(),
        total_quantity,
        lmt_price,
        aux_price,
        tif: tif.to_owned(),
        account: account.to_owned(),
        order_ref,
        what_if,
        transmit: true,
        outside_rth: false,
    })
}

pub fn apply_change_to_order(
    existing: &OpenOrderMsg,
    change: &OrderChange,
    what_if: bool,
) -> Result<OrderRequest> {
    let mut lmt_price = existing.lmt_price.clone();
    let mut aux_price = existing.aux_price.clone();
    let mut total_quantity = existing.total_quantity.clone();

    if let Some(price) = change.price {
        lmt_price = Some(price.normalize().to_string());
    }
    if let Some(size) = change.size {
        total_quantity = size.normalize().to_string();
    }
    if let Some(stop_price) = change.stop_price {
        aux_price = Some(stop_price.normalize().to_string());
    }

    let order_type = match existing.order_type.as_str() {
        "MKT" | "LMT" | "STP LMT" => existing.order_type.clone(),
        other => {
            return Err(BrokerError::unsupported(format!(
                "Cannot edit IBKR order type {other}."
            )));
        }
    };

    Ok(OrderRequest {
        action: existing.action.clone(),
        order_type,
        total_quantity,
        lmt_price,
        aux_price,
        tif: if existing.tif.is_empty() {
            "DAY".to_owned()
        } else {
            existing.tif.clone()
        },
        account: existing.account.clone(),
        order_ref: existing.order_ref.clone(),
        what_if,
        transmit: true,
        outside_rth: false,
    })
}

pub fn status_from_ibkr(status: &str) -> OrderStatus {
    match status.trim() {
        "PendingSubmit" | "PreSubmitted" | "ApiPending" => OrderStatus::Pending,
        "Submitted" => OrderStatus::Open,
        "PendingCancel" | "ApiCancelled" => OrderStatus::CancelQueued,
        "Filled" => OrderStatus::Filled,
        "Cancelled" => OrderStatus::Cancelled,
        "Inactive" => OrderStatus::Failed,
        _ => OrderStatus::Unknown,
    }
}

pub fn live_order_from_open(msg: &OpenOrderMsg) -> LiveOrder {
    let side = if msg.action.eq_ignore_ascii_case("SELL") {
        Side::Sell
    } else {
        Side::Buy
    };
    let order_type = match msg.order_type.trim() {
        "MKT" => OrderType::Market,
        "LMT" => OrderType::Limit,
        "STP LMT" | "STP_LMT" => OrderType::StopLimit,
        _ => OrderType::Other,
    };
    let size = parse_decimal(&msg.total_quantity).map(OrderSize::Base);
    let limit_price = msg
        .lmt_price
        .as_deref()
        .and_then(parse_decimal)
        .filter(|p| *p > Decimal::ZERO);
    let stop_price = msg
        .aux_price
        .as_deref()
        .and_then(parse_decimal)
        .filter(|p| *p > Decimal::ZERO);
    let stop_direction = match (order_type, stop_price, limit_price) {
        (OrderType::StopLimit, Some(stop), Some(limit)) => {
            Some(StopDirection::for_stop(side, stop, limit))
        }
        _ => None,
    };

    LiveOrder {
        id: OrderId::new(msg.order_id.to_string()),
        client_id: (!msg.order_ref.trim().is_empty())
            .then(|| ClientOrderId::new(msg.order_ref.trim())),
        product: ProductId::new(msg.contract.symbol.to_uppercase()),
        side,
        order_type,
        status: status_from_ibkr(&msg.state.status),
        tif: tif_from_ibkr(&msg.tif),
        size,
        limit_price,
        stop_price,
        stop_direction,
        post_only: false,
        filled_size: Decimal::ZERO,
        filled_value: Decimal::ZERO,
        average_price: None,
        fees: Decimal::ZERO,
        created_ms: None,
        updated_ms: None,
        reason: (!msg.state.warning_text.trim().is_empty())
            .then(|| msg.state.warning_text.trim().to_owned()),
        stop_triggered: false,
    }
}

pub fn preview_from_state(draft: &OrderDraft, state: &OrderStateInfo) -> OrderPreview {
    let base_size = draft.base_size();
    let fees = state
        .commission
        .or(state.max_commission)
        .or(state.min_commission)
        .and_then(decimal_from_f64)
        .filter(|d| *d >= Decimal::ZERO);
    let quote_size = match (base_size, draft.working_price()) {
        (Some(qty), Some(price)) => Some(qty * price),
        _ => None,
    };
    let order_total = match (quote_size, fees) {
        (Some(q), Some(f)) => Some(q + f),
        (Some(q), None) => Some(q),
        _ => None,
    };
    let mut warnings = Vec::new();
    if !state.warning_text.trim().is_empty() {
        warnings.push(state.warning_text.trim().to_owned());
    }
    let problems = if state.status.eq_ignore_ascii_case("Inactive") {
        vec![Problem {
            code: None,
            text: if state.warning_text.trim().is_empty() {
                "IB Gateway marked this order preview inactive.".to_owned()
            } else {
                state.warning_text.trim().to_owned()
            },
        }]
    } else {
        Vec::new()
    };
    OrderPreview {
        order_total,
        fees,
        base_size,
        quote_size,
        best_bid: None,
        best_ask: None,
        estimated_average_price: draft.working_price(),
        slippage: None,
        problems,
        warnings,
    }
}

pub fn fill_from_execution(
    exec: &ExecutionMsg,
    commissions: &HashMap<String, &CommissionMsg>,
    fallback_time_ms: i64,
) -> Option<LiveFill> {
    let size = parse_decimal(&exec.shares).or_else(|| decimal_from_f64(0.0))?;
    let price = decimal_from_f64(exec.price)?;
    let fee = commissions
        .get(&exec.exec_id)
        .and_then(|c| decimal_from_f64(c.commission))
        .filter(|f| *f >= Decimal::ZERO)
        .unwrap_or(Decimal::ZERO);
    let side = if exec.side.eq_ignore_ascii_case("SLD") || exec.side.eq_ignore_ascii_case("SELL") {
        Side::Sell
    } else {
        Side::Buy
    };
    Some(LiveFill {
        id: exec.exec_id.clone(),
        order_id: OrderId::new(exec.order_id.to_string()),
        product: ProductId::new(exec.contract.symbol.to_uppercase()),
        side,
        price,
        size,
        fee,
        liquidity: None,
        time_ms: degenview_ibkr_wire::types::parse_ibkr_timestamp_ms(&exec.time)
            .unwrap_or(fallback_time_ms),
    })
}

pub fn balance_from_position(account: &AccountId, pos: &PositionMsg) -> Option<Balance> {
    let qty = parse_decimal(&pos.position).filter(|q| *q > Decimal::ZERO)?;
    let symbol = symbol_of(&pos.contract.symbol)?;
    Some(Balance {
        account: account.clone(),
        asset: symbol,
        available: qty,
        held: Decimal::ZERO,
    })
}
