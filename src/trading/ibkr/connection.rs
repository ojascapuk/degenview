//! Authenticated Interactive Brokers TWS / IB Gateway session (`degenview_brokers::Connection`).

use super::mapping::{
    accounts_from_list, apply_change_to_order, balance_from_position, fill_from_execution,
    live_order_from_open, map_net_error, order_request_from_draft, parse_decimal,
    preview_from_state, quote_from_tick, spec_from_details, status_from_ibkr, symbol_of,
};
use crate::service::net::ibkr::{GatewayEvent, IbkrClient};
use degenview_brokers::error::{BrokerError, ErrorKind, Result};
use degenview_brokers::model::capabilities::{Capabilities, Tradability};
use degenview_brokers::model::events::{EventSink, StreamEvent};
use degenview_brokers::model::orders::{
    CancelOutcome, CancelResult, EditOutcome, EditPreview, FeeSummary, FillFilter, HistoryFilter,
    OrderChange, OrderPreview, Page, PlacedOrder,
};
use degenview_brokers::model::types::{
    AccountId, Balance, BrokerId, ClientOrderId, LiveFill, LiveOrder, OrderDraft, OrderId,
    OrderType, Permissions, ProductId, ProductSpec, Quote, TifKind,
};
use degenview_brokers::{Clock, Connection, Session, StreamHandle};
use degenview_ibkr_wire::types::{Contract, OpenOrderMsg};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

pub struct IbkrConnection {
    broker_id: BrokerId,
    client: Arc<IbkrClient>,
    session: Session,
    clock: Arc<dyn Clock>,
}

impl IbkrConnection {
    pub fn open(
        broker_id: BrokerId,
        live: bool,
        client: IbkrClient,
        clock: Arc<dyn Clock>,
    ) -> Result<Self> {
        let client = Arc::new(client);
        let accounts = accounts_from_list(client.accounts(), live);
        if accounts.is_empty() {
            return Err(BrokerError::new(
                ErrorKind::Invalid,
                "IB Gateway returned no managed accounts.",
            ));
        }
        let session = Session {
            permissions: Permissions {
                can_view: true,
                can_trade: true,
                can_transfer: false,
            },
            accounts,
        };
        Ok(Self {
            broker_id,
            client,
            session,
            clock,
        })
    }

    fn primary_account(&self) -> AccountId {
        self.session
            .accounts
            .first()
            .map(|a| a.id.clone())
            .unwrap_or_default()
    }

    fn find_raw_open_order(&self, id: &OrderId) -> Result<OpenOrderMsg> {
        let wanted: i32 = id.as_str().trim().parse().map_err(|_| {
            BrokerError::new(ErrorKind::NotFound, format!("Unknown IBKR order ID `{id}`."))
        })?;
        self.client
            .open_orders()
            .map_err(map_net_error)?
            .into_iter()
            .find(|o| o.order_id == wanted)
            .ok_or_else(|| {
                BrokerError::new(ErrorKind::NotFound, format!("Order {id} is no longer open."))
            })
    }
}

impl Connection for IbkrConnection {
    fn broker(&self) -> BrokerId {
        self.broker_id
    }

    fn session(&self) -> &Session {
        &self.session
    }

    fn balances(&self) -> Result<Vec<Balance>> {
        let account = self.primary_account();
        let summary = self.client.account_summary().map_err(map_net_error)?;
        let cash_row = summary
            .iter()
            .find(|row| row.tag == "TotalCashValue" || row.tag == "SettledCash");
        let cash = cash_row
            .and_then(|row| parse_decimal(&row.value))
            .unwrap_or_default();
        let cash_currency = cash_row
            .map(|row| row.currency.trim())
            .filter(|currency| !currency.is_empty())
            .map(str::to_ascii_uppercase)
            .unwrap_or_else(|| "USD".to_owned());
        let mut out = vec![Balance {
            account: account.clone(),
            asset: cash_currency,
            available: cash,
            held: degenview_brokers::Decimal::ZERO,
        }];
        for pos in self.client.positions().map_err(map_net_error)? {
            if let Some(bal) = balance_from_position(&account, &pos) {
                out.push(bal);
            }
        }
        Ok(out)
    }

    fn products(&self) -> Result<Vec<ProductSpec>> {
        Ok(Vec::new())
    }

    fn product(&self, id: &ProductId) -> Result<ProductSpec> {
        let Some(sym) = symbol_of(id.as_str()) else {
            return Err(BrokerError::unsupported(format!(
                "{id} is not a recognized US stock/ETF ticker on Interactive Brokers."
            )));
        };
        let details = self
            .client
            .contract_details(&Contract::us_stock(&sym))
            .map_err(map_net_error)?;
        let first = details.first().ok_or_else(|| {
            BrokerError::new(
                ErrorKind::NotFound,
                format!("No IBKR contract details found for {sym}."),
            )
        })?;
        Ok(spec_from_details(id, first, self.clock.now_ms()))
    }

    fn quote(&self, id: &ProductId) -> Result<Quote> {
        let Some(sym) = symbol_of(id.as_str()) else {
            return Err(BrokerError::new(
                ErrorKind::NotFound,
                format!("Unknown ticker {id}."),
            ));
        };
        let tick = self
            .client
            .snapshot_quote(&Contract::us_stock(&sym))
            .map_err(map_net_error)?;
        quote_from_tick(tick.bid, tick.ask, tick.last.or(tick.close), self.clock.now_ms())
            .ok_or_else(|| BrokerError::new(ErrorKind::NotFound, format!("No quote for {sym}.")))
    }

    fn capabilities(&self, spec: &ProductSpec) -> Capabilities {
        if let Some(reason) = spec.restrictions.blocked_reason() {
            return Capabilities::blocked(reason);
        }
        Capabilities {
            tradable: Tradability::Yes,
            order_types: vec![OrderType::Market, OrderType::Limit, OrderType::StopLimit],
            tif: vec![
                TifKind::Day,
                TifKind::GoodTilCancelled,
                TifKind::ImmediateOrCancel,
            ],
            stop_limit_tif: vec![TifKind::Day, TifKind::GoodTilCancelled],
            post_only: false,
            quote_sized_market: false,
            native_edit: true,
            atomic_replace: false,
            brackets: false,
        }
    }

    fn preview(&self, draft: &OrderDraft) -> Result<OrderPreview> {
        let Some(sym) = symbol_of(draft.product.as_str()) else {
            return Err(BrokerError::invalid(format!(
                "Invalid symbol {}.",
                draft.product
            )));
        };
        let req = order_request_from_draft(draft, self.primary_account().as_str(), None, true)?;
        let state = self
            .client
            .what_if_order(&Contract::us_stock(&sym), &req)
            .map_err(map_net_error)?;
        Ok(preview_from_state(draft, &state))
    }

    fn place(&self, draft: &OrderDraft, client_id: &ClientOrderId) -> Result<PlacedOrder> {
        let Some(sym) = symbol_of(draft.product.as_str()) else {
            return Err(BrokerError::invalid(format!(
                "Invalid symbol {}.",
                draft.product
            )));
        };
        let req = order_request_from_draft(
            draft,
            self.primary_account().as_str(),
            Some(client_id),
            false,
        )?;
        let order_id = self
            .client
            .place_order(&Contract::us_stock(&sym), &req)
            .map_err(map_net_error)?;
        Ok(PlacedOrder {
            order_id: OrderId::new(order_id.to_string()),
            product: ProductId::new(sym),
            side: draft.side,
        })
    }

    fn cancel(&self, orders: &[OrderId]) -> Result<Vec<CancelResult>> {
        let mut results = Vec::with_capacity(orders.len());
        for order_id in orders {
            let outcome = match order_id.as_str().trim().parse::<i32>() {
                Ok(num) => match self.client.cancel_order(num) {
                    Ok(()) => CancelOutcome::Requested,
                    Err(err) => CancelOutcome::Rejected(err.to_string()),
                },
                Err(_) => CancelOutcome::NotFound,
            };
            results.push(CancelResult {
                order_id: order_id.clone(),
                outcome,
            });
        }
        Ok(results)
    }

    fn preview_edit(&self, order: &LiveOrder, change: &OrderChange) -> Result<EditPreview> {
        let existing = self.find_raw_open_order(&order.id)?;
        let sym = existing.contract.symbol.to_uppercase();
        let req = apply_change_to_order(&existing, change, true)?;
        let state = self
            .client
            .what_if_order(&Contract::us_stock(&sym), &req)
            .map_err(map_net_error)?;
        let base_size = change
            .size
            .or_else(|| parse_decimal(&existing.total_quantity));
        let price = change
            .price
            .or_else(|| existing.lmt_price.as_deref().and_then(parse_decimal));
        let fees = state
            .commission
            .and_then(super::mapping::decimal_from_f64)
            .filter(|f| *f >= degenview_brokers::Decimal::ZERO);
        let quote_size = match (base_size, price) {
            (Some(s), Some(p)) => Some(s * p),
            _ => None,
        };
        let order_total = match (quote_size, fees) {
            (Some(q), Some(f)) => Some(q + f),
            (Some(q), None) => Some(q),
            _ => None,
        };
        Ok(EditPreview {
            order_total,
            fees,
            base_size,
            quote_size,
            best_bid: None,
            best_ask: None,
            problems: Vec::new(),
            base: None,
        })
    }

    fn amend(&self, order: &LiveOrder, change: &OrderChange) -> Result<EditOutcome> {
        let existing = self.find_raw_open_order(&order.id)?;
        let sym = existing.contract.symbol.to_uppercase();
        let req = apply_change_to_order(&existing, change, false)?;
        self.client
            .place_order_with_id(existing.order_id, &Contract::us_stock(&sym), &req)
            .map_err(map_net_error)?;
        Ok(EditOutcome::Native)
    }

    fn order(&self, id: &OrderId) -> Result<LiveOrder> {
        self.find_raw_open_order(id).map(|o| live_order_from_open(&o))
    }

    fn open_orders(&self) -> Result<Vec<LiveOrder>> {
        let orders = self.client.open_orders().map_err(map_net_error)?;
        Ok(orders.iter().map(live_order_from_open).collect())
    }

    fn order_history(
        &self,
        _filter: &HistoryFilter,
        _cursor: Option<&str>,
    ) -> Result<Page<LiveOrder>> {
        let orders = self.open_orders()?;
        Ok(Page {
            items: orders,
            next_cursor: None,
        })
    }

    fn fills(&self, filter: &FillFilter, _cursor: Option<&str>) -> Result<Page<LiveFill>> {
        let account = self.primary_account();
        let (execs, comms) = self
            .client
            .executions(account.as_str())
            .map_err(map_net_error)?;
        let by_exec: HashMap<String, &_> = comms
            .iter()
            .map(|c| (c.exec_id.clone(), c))
            .collect();
        let now = self.clock.now_ms();
        let mut items: Vec<LiveFill> = execs
            .iter()
            .filter_map(|e| fill_from_execution(e, &by_exec, now))
            .filter(|f| {
                filter
                    .product
                    .as_ref()
                    .is_none_or(|p| p == &f.product)
                    && filter.order.as_ref().is_none_or(|o| o == &f.order_id)
            })
            .collect();
        if filter.limit > 0 && items.len() > filter.limit as usize {
            items.truncate(filter.limit as usize);
        }
        Ok(Page {
            items,
            next_cursor: None,
        })
    }

    fn find_by_client_id(
        &self,
        client_id: &ClientOrderId,
        _since_ms: i64,
    ) -> Result<Option<LiveOrder>> {
        let orders = self.open_orders()?;
        Ok(orders
            .into_iter()
            .find(|o| o.client_id.as_ref() == Some(client_id)))
    }

    fn fee_summary(&self) -> Result<FeeSummary> {
        Ok(FeeSummary {
            tier: "IBKR Pro / Lite (per-order via whatIf)".to_owned(),
            maker_rate: None,
            taker_rate: None,
        })
    }

    fn open_stream(&self, sink: Arc<dyn EventSink>) -> Result<StreamHandle> {
        let stop = Arc::new(AtomicBool::new(false));
        let reconnect = Arc::new(AtomicBool::new(false));
        let rx = self.client.subscribe_events();
        let initial_orders = self.open_orders().unwrap_or_default();
        let stop_flag = Arc::clone(&stop);
        let reconnect_flag = Arc::clone(&reconnect);
        let client = Arc::clone(&self.client);

        let thread = std::thread::Builder::new()
            .name(format!("{}-stream", self.broker_id.as_str()))
            .spawn(move || {
                let mut orders_by_id: HashMap<OrderId, LiveOrder> = initial_orders
                    .iter()
                    .cloned()
                    .map(|o| (o.id.clone(), o))
                    .collect();
                sink.event(StreamEvent::Connected);
                sink.event(StreamEvent::Orders {
                    orders: initial_orders,
                    snapshot: true,
                });

                while !stop_flag.load(Ordering::Acquire) {
                    if reconnect_flag.swap(false, Ordering::AcqRel)
                        && let Ok(list) = client.open_orders()
                    {
                        let refreshed: Vec<LiveOrder> =
                            list.iter().map(live_order_from_open).collect();
                        for o in &refreshed {
                            orders_by_id.insert(o.id.clone(), o.clone());
                        }
                        sink.event(StreamEvent::Connected);
                        sink.event(StreamEvent::Orders {
                            orders: refreshed,
                            snapshot: true,
                        });
                    }

                    match rx.recv_timeout(Duration::from_millis(client.config.stream_poll_ms)) {
                        Ok(GatewayEvent::OpenOrder(msg)) => {
                            let order = live_order_from_open(&msg);
                            orders_by_id.insert(order.id.clone(), order.clone());
                            sink.event(StreamEvent::Orders {
                                orders: vec![order],
                                snapshot: false,
                            });
                        }
                        Ok(GatewayEvent::OrderStatus(msg)) => {
                            let id = OrderId::new(msg.order_id.to_string());
                            if let Some(order) = orders_by_id.get_mut(&id) {
                                order.status = status_from_ibkr(&msg.status);
                                if let Some(filled) = parse_decimal(&msg.filled) {
                                    order.filled_size = filled;
                                }
                                if let Some(avg) =
                                    super::mapping::decimal_from_f64(msg.avg_fill_price)
                                        .filter(|p| *p > degenview_brokers::Decimal::ZERO)
                                {
                                    order.average_price = Some(avg);
                                    order.filled_value = avg * order.filled_size;
                                }
                                sink.event(StreamEvent::Orders {
                                    orders: vec![order.clone()],
                                    snapshot: false,
                                });
                            }
                        }
                        Ok(GatewayEvent::Disconnected(reason)) => {
                            sink.event(StreamEvent::Disconnected { reason });
                            break;
                        }
                        Ok(GatewayEvent::Error(error)) if error.code == 1101 => {
                            reconnect_flag.store(true, Ordering::Release);
                        }
                        Ok(_) => {}
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                            sink.event(StreamEvent::Disconnected {
                                reason: "IB Gateway reader closed".to_owned(),
                            });
                            break;
                        }
                    }
                }
            })
            .map_err(|err| BrokerError::new(ErrorKind::Transient, err.to_string()))?;

        Ok(StreamHandle::new(stop, reconnect, thread))
    }
}
