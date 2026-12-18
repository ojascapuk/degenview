//! Outgoing TWS / IB Gateway wire message encoders (server versions 176..=187).

use crate::WireError;
use crate::frame::encode_message;
use crate::types::{Contract, OrderRequest};

/// `START_API` (msg 71, v2).
pub fn start_api(client_id: i32) -> Result<Vec<u8>, WireError> {
    let cid = client_id.to_string();
    encode_message(&["71", "2", &cid, ""])
}

/// `REQ_IDS` (msg 8, v1).
pub fn req_ids() -> Result<Vec<u8>, WireError> {
    encode_message(&["8", "1", "1"])
}

/// `REQ_MANAGED_ACCTS` (msg 17, v1).
pub fn req_managed_accts() -> Result<Vec<u8>, WireError> {
    encode_message(&["17", "1"])
}

/// `REQ_CURRENT_TIME` (msg 49, v1).
pub fn req_current_time() -> Result<Vec<u8>, WireError> {
    encode_message(&["49", "1"])
}

/// `REQ_MARKET_DATA_TYPE` (msg 59, v1). `1` = Live, `3` = Delayed.
pub fn req_market_data_type(kind: i32) -> Result<Vec<u8>, WireError> {
    let kind = kind.to_string();
    encode_message(&["59", "1", &kind])
}

/// `REQ_MATCHING_SYMBOLS` (msg 81).
pub fn req_matching_symbols(req_id: i32, pattern: &str) -> Result<Vec<u8>, WireError> {
    let req_id = req_id.to_string();
    encode_message(&["81", &req_id, pattern])
}

/// `REQ_CONTRACT_DATA` (msg 9, v8).
pub fn req_contract_details(req_id: i32, contract: &Contract) -> Result<Vec<u8>, WireError> {
    let req_id = req_id.to_string();
    let mut fields = vec!["9".to_owned(), "8".to_owned(), req_id];
    push_contract(&mut fields, contract);
    fields.push("0".to_owned()); // includeExpired
    fields.push(String::new()); // secIdType
    fields.push(String::new()); // secId
    fields.push(String::new()); // issuerId (>= 176)
    encode_owned(&fields)
}

/// Parameters for `REQ_HISTORICAL_DATA` (msg 20).
#[derive(Clone, Copy, Debug)]
pub struct HistoricalDataParams<'a> {
    pub req_id: i32,
    pub contract: &'a Contract,
    pub end_date_time: &'a str,
    pub duration: &'a str,
    pub bar_size: &'a str,
    pub what_to_show: &'a str,
    pub use_rth: bool,
    pub keep_up_to_date: bool,
}

/// `REQ_HISTORICAL_DATA` (msg 20, no version field for server >= 124).
pub fn req_historical_data(params: &HistoricalDataParams<'_>) -> Result<Vec<u8>, WireError> {
    let req_id = params.req_id.to_string();
    let mut fields = vec!["20".to_owned(), req_id];
    push_contract(&mut fields, params.contract);
    fields.push("0".to_owned()); // includeExpired
    fields.push(params.end_date_time.to_owned());
    fields.push(params.bar_size.to_owned());
    fields.push(params.duration.to_owned());
    fields.push(flag(params.use_rth).to_owned());
    fields.push(params.what_to_show.to_owned());
    fields.push("2".to_owned()); // formatDate = 2 (epoch seconds / YYYYMMDD)
    fields.push(flag(params.keep_up_to_date).to_owned());
    fields.push(String::new()); // chartOptions
    encode_owned(&fields)
}

/// `CANCEL_HISTORICAL_DATA` (msg 25, v1).
pub fn cancel_historical_data(req_id: i32) -> Result<Vec<u8>, WireError> {
    let req_id = req_id.to_string();
    encode_message(&["25", "1", &req_id])
}

/// `REQ_MKT_DATA` (msg 1, v11).
pub fn req_mkt_data(req_id: i32, contract: &Contract, snapshot: bool) -> Result<Vec<u8>, WireError> {
    let req_id = req_id.to_string();
    let mut fields = vec!["1".to_owned(), "11".to_owned(), req_id];
    push_contract(&mut fields, contract);
    fields.push("0".to_owned()); // deltaNeutralContract = false
    fields.push(String::new()); // genericTickList
    fields.push(flag(snapshot).to_owned());
    fields.push("0".to_owned()); // regulatorySnapshot
    fields.push(String::new()); // mktDataOptions
    encode_owned(&fields)
}

/// `CANCEL_MKT_DATA` (msg 2, v2).
pub fn cancel_mkt_data(req_id: i32) -> Result<Vec<u8>, WireError> {
    let req_id = req_id.to_string();
    encode_message(&["2", "2", &req_id])
}

/// `PLACE_ORDER` (msg 3, server version >= 176).
///
/// Field layout follows TWS `EClient::placeOrder` for `server_version >= 176`
/// (`faProfile` is omitted from `server_version >= 177`).
pub fn place_order(
    server_version: i32,
    order_id: i32,
    contract: &Contract,
    order: &OrderRequest,
) -> Result<Vec<u8>, WireError> {
    let mut fields = vec!["3".to_owned(), order_id.to_string()];
    push_contract(&mut fields, contract);
    fields.push(String::new()); // secIdType
    fields.push(String::new()); // secId

    // Main order fields
    fields.push(order.action.clone());
    fields.push(order.total_quantity.clone());
    fields.push(order.order_type.clone());
    fields.push(order.lmt_price.clone().unwrap_or_default());
    fields.push(order.aux_price.clone().unwrap_or_default());

    // Extended order fields
    fields.push(order.tif.clone());
    fields.push(String::new()); // ocaGroup
    fields.push(order.account.clone());
    fields.push(String::new()); // openClose
    fields.push("0".to_owned()); // origin (Customer)
    fields.push(order.order_ref.clone());
    fields.push(flag(order.transmit).to_owned());
    fields.push("0".to_owned()); // parentId
    fields.push("0".to_owned()); // blockOrder
    fields.push("0".to_owned()); // sweepToFill
    fields.push("0".to_owned()); // displaySize
    fields.push("0".to_owned()); // triggerMethod
    fields.push(flag(order.outside_rth).to_owned());
    fields.push("0".to_owned()); // hidden
    fields.push(String::new()); // sharesAllocation (deprecated)
    fields.push("0".to_owned()); // discretionaryAmt
    fields.push(String::new()); // goodAfterTime
    fields.push(String::new()); // goodTillDate
    fields.push(String::new()); // faGroup
    fields.push(String::new()); // faMethod
    fields.push(String::new()); // faPercentage
    if server_version < 177 {
        fields.push(String::new()); // faProfile (removed in 177)
    }
    fields.push(String::new()); // modelCode
    fields.push("0".to_owned()); // shortSaleSlot
    fields.push(String::new()); // designatedLocation
    fields.push("-1".to_owned()); // exemptCode
    fields.push("0".to_owned()); // ocaType
    fields.push(String::new()); // rule80A
    fields.push(String::new()); // settlingFirm
    fields.push("0".to_owned()); // allOrNone
    fields.push(String::new()); // minQty
    fields.push(String::new()); // percentOffset
    fields.push("0".to_owned()); // auctionStrategy
    fields.push(String::new()); // startingPrice
    fields.push(String::new()); // stockRefPrice
    fields.push(String::new()); // delta
    fields.push(String::new()); // stockRangeLower
    fields.push(String::new()); // stockRangeUpper
    fields.push("0".to_owned()); // overridePercentageConstraints
    fields.push(String::new()); // volatility
    fields.push(String::new()); // volatilityType
    fields.push(String::new()); // deltaNeutralOrderType
    fields.push(String::new()); // deltaNeutralAuxPrice
    fields.push("0".to_owned()); // continuousUpdate
    fields.push(String::new()); // referencePriceType
    fields.push(String::new()); // trailStopPrice
    fields.push(String::new()); // trailingPercent
    fields.push(String::new()); // scaleInitLevelSize
    fields.push(String::new()); // scaleSubsLevelSize
    fields.push(String::new()); // scalePriceIncrement
    fields.push(String::new()); // scaleTable
    fields.push(String::new()); // activeStartTime
    fields.push(String::new()); // activeStopTime
    fields.push(String::new()); // hedgeType
    fields.push("0".to_owned()); // optOutSmartRouting
    fields.push(String::new()); // clearingAccount
    fields.push(String::new()); // clearingIntent
    fields.push("0".to_owned()); // notHeld
    fields.push("0".to_owned()); // deltaNeutralContract = false
    fields.push(String::new()); // algoStrategy
    fields.push(String::new()); // algoId
    fields.push(flag(order.what_if).to_owned());
    fields.push(String::new()); // orderMiscOptions
    fields.push("0".to_owned()); // solicited
    fields.push("0".to_owned()); // randomizeSize
    fields.push("0".to_owned()); // randomizePrice
    fields.push("0".to_owned()); // conditions count
    fields.push(String::new()); // adjustedOrderType
    fields.push(String::new()); // triggerPrice
    fields.push(String::new()); // lmtPriceOffset
    fields.push(String::new()); // adjustedStopPrice
    fields.push(String::new()); // adjustedStopLimitPrice
    fields.push(String::new()); // adjustedTrailingAmount
    fields.push("0".to_owned()); // adjustableTrailingUnit
    fields.push(String::new()); // extOperator
    fields.push(String::new()); // softDollarTier name
    fields.push(String::new()); // softDollarTier value
    fields.push(String::new()); // cashQty
    fields.push(String::new()); // mifid2DecisionMaker
    fields.push(String::new()); // mifid2DecisionAlgo
    fields.push(String::new()); // mifid2ExecutionTrader
    fields.push(String::new()); // mifid2ExecutionAlgo
    fields.push("0".to_owned()); // dontUseAutoPriceForHedge
    fields.push("0".to_owned()); // isOmsContainer
    fields.push("0".to_owned()); // discretionaryUpToLimitPrice
    fields.push(String::new()); // usePriceMgmtAlgo
    fields.push(String::new()); // duration
    fields.push(String::new()); // postToAts
    fields.push(String::new()); // autoCancelParent
    fields.push(String::new()); // advancedErrorOverride
    fields.push(String::new()); // manualOrderTime
    fields.push(String::new()); // minTradeQty
    fields.push(String::new()); // minCompeteSize
    fields.push(String::new()); // competeAgainstBestOffset
    fields.push(String::new()); // midOffsetAtWhole
    fields.push(String::new()); // midOffsetAtHalf
    if server_version >= 183 {
        fields.push(String::new()); // customerAccount
        fields.push("0".to_owned()); // professionalCustomer
    }

    encode_owned(&fields)
}

/// `CANCEL_ORDER` (msg 4, v1).
pub fn cancel_order(order_id: i32) -> Result<Vec<u8>, WireError> {
    let oid = order_id.to_string();
    encode_message(&["4", "1", &oid, ""])
}

/// `REQ_OPEN_ORDERS` (msg 5, v1).
pub fn req_open_orders() -> Result<Vec<u8>, WireError> {
    encode_message(&["5", "1"])
}

/// `REQ_ALL_OPEN_ORDERS` (msg 16, v1).
pub fn req_all_open_orders() -> Result<Vec<u8>, WireError> {
    encode_message(&["16", "1"])
}

/// `REQ_EXECUTIONS` (msg 7, v3).
pub fn req_executions(req_id: i32, account: &str) -> Result<Vec<u8>, WireError> {
    let req_id = req_id.to_string();
    encode_message(&["7", "3", &req_id, "", account, "", "", "", "", ""])
}

/// `REQ_POSITIONS` (msg 61, v1).
pub fn req_positions() -> Result<Vec<u8>, WireError> {
    encode_message(&["61", "1"])
}

/// `CANCEL_POSITIONS` (msg 64, v1).
pub fn cancel_positions() -> Result<Vec<u8>, WireError> {
    encode_message(&["64", "1"])
}

/// `REQ_ACCOUNT_SUMMARY` (msg 62, v1).
pub fn req_account_summary(req_id: i32, group: &str, tags: &str) -> Result<Vec<u8>, WireError> {
    let req_id = req_id.to_string();
    encode_message(&["62", "1", &req_id, group, tags])
}

/// `CANCEL_ACCOUNT_SUMMARY` (msg 63, v1).
pub fn cancel_account_summary(req_id: i32) -> Result<Vec<u8>, WireError> {
    let req_id = req_id.to_string();
    encode_message(&["63", "1", &req_id])
}

fn push_contract(fields: &mut Vec<String>, contract: &Contract) {
    fields.push(contract.con_id.to_string());
    fields.push(contract.symbol.clone());
    fields.push(contract.sec_type.clone());
    fields.push(contract.last_trade_date.clone());
    fields.push(
        contract
            .strike
            .map_or_else(|| "0".to_owned(), |strike| strike.to_string()),
    );
    fields.push(contract.right.clone());
    fields.push(contract.multiplier.clone());
    fields.push(contract.exchange.clone());
    fields.push(contract.primary_exchange.clone());
    fields.push(contract.currency.clone());
    fields.push(contract.local_symbol.clone());
    fields.push(contract.trading_class.clone());
}

fn encode_owned(fields: &[String]) -> Result<Vec<u8>, WireError> {
    let refs: Vec<&str> = fields.iter().map(String::as_str).collect();
    encode_message(&refs)
}

const fn flag(value: bool) -> &'static str {
    if value { "1" } else { "0" }
}
