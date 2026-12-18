//! Stateful in-process loopback mock IB Gateway for offline protocol and transport tests.

use std::collections::BTreeMap;
use std::io::{self, Read};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use degenview_ibkr_wire::frame::{API_PREFIX, encode_message, read_frame, split_fields, write_raw};
use degenview_market_core::lock::lock;

#[derive(Clone, Debug)]
struct FakeOrder {
    order_id: i32,
    symbol: String,
    action: String,
    qty: String,
    order_type: String,
    lmt_price: String,
    aux_price: String,
    tif: String,
    account: String,
    order_ref: String,
    status: String,
}

#[derive(Default)]
pub struct FakeState {
    pub read_only: bool,
    pub history_requests: usize,
    pub split_history: bool,
    pub hold_history: bool,
    pub cancelled_history: Option<i32>,
    pub pacing_error_on_history: bool,
    pub connectivity_loss_on_history: bool,
    pub malformed_history_frame: bool,
    pub premature_request: bool,
    pub saw_market_data_type: bool,
    orders: BTreeMap<i32, FakeOrder>,
}

pub struct FakeGateway {
    pub port: u16,
    pub state: Arc<Mutex<FakeState>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl FakeGateway {
    pub fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback fake gateway");
        let port = listener.local_addr().expect("local addr").port();
        listener
            .set_nonblocking(true)
            .expect("nonblocking fake listener");
        let stop = Arc::new(AtomicBool::new(false));
        let state = Arc::new(Mutex::new(FakeState::default()));

        let stop_bg = Arc::clone(&stop);
        let state_bg = Arc::clone(&state);
        let thread = std::thread::spawn(move || {
            let mut handlers = Vec::new();
            while !stop_bg.load(Ordering::Acquire) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let s = Arc::clone(&state_bg);
                        let st = Arc::clone(&stop_bg);
                        handlers.push(std::thread::spawn(move || handle_client(stream, s, st)));
                    }
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
            for h in handlers {
                let _ = h.join();
            }
        });

        Self {
            port,
            state,
            stop,
            thread: Some(thread),
        }
    }
}

impl Drop for FakeGateway {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.thread.take() {
            let _ = handle.join();
        }
    }
}

fn handle_client(mut stream: TcpStream, state: Arc<Mutex<FakeState>>, stop: Arc<AtomicBool>) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_millis(100)));

    let mut magic = [0_u8; 4];
    if stream.read_exact(&mut magic).is_err() || magic.as_slice() != API_PREFIX {
        return;
    }
    if read_frame(&mut stream).is_err() {
        return;
    }
    if encode_message(&["178", "20261218 09:30:00 America/New_York"])
        .and_then(|f| write_raw(&mut stream, &f))
        .is_err()
    {
        return;
    }

    let mut api_ready = false;
    while !stop.load(Ordering::Acquire) {
        let payload = match read_frame(&mut stream) {
            Ok(p) => p,
            Err(degenview_ibkr_wire::WireError::Io(err))
                if matches!(
                    err.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) =>
            {
                continue;
            }
            Err(_) => break,
        };
        let Ok(fields) = split_fields(&payload) else {
            break;
        };
        if fields.is_empty() {
            continue;
        }
        if fields[0] != "71" && !api_ready {
            lock(&state).premature_request = true;
            continue;
        }
        match fields[0] {
            // START_API
            "71" => {
                // Simulate IB Gateway accepting `startApi` asynchronously so premature requests
                // sent in the same burst as `START_API` are caught.
                std::thread::sleep(std::time::Duration::from_millis(25));
                send(&mut stream, &["9", "1", "100"]);
                send(&mut stream, &["15", "1", "DU1234567"]);
                send(&mut stream, &["4", "2", "-1", "2106", "OK:ushmds"]);
                send(&mut stream, &["4", "2", "-1", "2104", "OK:usfarm"]);
                api_ready = true;
            }
            // REQ_MARKET_DATA_TYPE
            "59" => {
                lock(&state).saw_market_data_type = true;
            }
            // REQ_MATCHING_SYMBOLS
            "81" => {
                let req_id = fields[1];
                let pattern = fields[2].to_uppercase();
                send(
                    &mut stream,
                    &[
                        "79",
                        req_id,
                        "1",
                        "265598",
                        &pattern,
                        "STK",
                        "NASDAQ",
                        "USD",
                        "1",
                        "OPT",
                        "APPLE INC",
                        "",
                    ],
                );
            }
            // REQ_CONTRACT_DATA
            "9" => {
                let req_id = fields[2];
                let symbol = fields[4];
                send(
                    &mut stream,
                    &[
                        "10",
                        req_id,
                        symbol,
                        "STK",
                        "",
                        "",
                        "",
                        "SMART",
                        "USD",
                        symbol,
                        "NMS",
                        symbol,
                        "265598",
                        "0.01",
                        "",
                        "LMT,MKT,STP LMT",
                        "SMART,NASDAQ",
                        "1",
                        "",
                        "APPLE INC",
                        "NASDAQ",
                        "",
                        "Technology",
                        "Computers",
                        "",
                        "US/Eastern",
                        "20261218:0930-1600",
                        "20261218:0930-1600",
                    ],
                );
                send(&mut stream, &["52", "1", req_id]);
            }
            "25" => {
                let mut state = lock(&state);
                state.cancelled_history = fields[2].parse().ok();
                state.hold_history = false;
                drop(state);
                send(&mut stream, &["17", fields[2], "start", "end", "0"]);
            }
            // REQ_HISTORICAL_DATA
            "20" => {
                lock(&state).history_requests += 1;
                let req_id = fields[1];
                if lock(&state).hold_history {
                    continue;
                }
                if lock(&state).connectivity_loss_on_history {
                    send(
                        &mut stream,
                        &[
                            "4",
                            "2",
                            "-1",
                            "1100",
                            "Connectivity between IBKR and Trader Workstation has been lost.",
                        ],
                    );
                    continue;
                }
                if lock(&state).malformed_history_frame {
                    send(&mut stream, &["17", req_id, "start", "end", "1", "bad-ts"]);
                    continue;
                }
                if lock(&state).pacing_error_on_history {
                    send(
                        &mut stream,
                        &[
                            "4",
                            "2",
                            req_id,
                            "162",
                            "Historical Market Data Service error message:pacing violation",
                        ],
                    );
                    continue;
                }
                let stream_history = fields[fields.len() - 2] == "1";
                let fields = &[
                    "17",
                    req_id,
                    "20261217 09:30:00",
                    "20261218 16:00:00",
                    "2",
                    "1734442200",
                    "190.00",
                    "192.00",
                    "189.50",
                    "191.25",
                    "10000",
                    "190.80",
                    "50",
                    "1734528600",
                    "191.30",
                    "193.00",
                    "191.00",
                    "192.75",
                    "12500",
                    "192.10",
                    "62",
                ];
                if lock(&state).split_history {
                    let frame = encode_message(fields).unwrap();
                    write_raw(&mut stream, &frame[..8]).unwrap();
                    // Simulate a stalled payload after the length and first few bytes.
                    std::thread::sleep(std::time::Duration::from_millis(350));
                    write_raw(&mut stream, &frame[8..]).unwrap();
                } else {
                    send(&mut stream, fields);
                }
                if stream_history {
                    send(
                        &mut stream,
                        &[
                            "90",
                            req_id,
                            "1",
                            "1734528600",
                            "191.30",
                            "193",
                            "191",
                            "192.88",
                            "13000",
                            "192.10",
                        ],
                    );
                }
            }
            // REQ_MKT_DATA
            "1" => {
                let req_id = fields[2];
                send(&mut stream, &["1", "6", req_id, "1", "192.70", "5", "0"]);
                send(&mut stream, &["1", "6", req_id, "2", "192.75", "8", "0"]);
                send(&mut stream, &["1", "6", req_id, "4", "192.73", "1", "0"]);
                if fields[fields.len() - 3] == "0" {
                    send(&mut stream, &["4", "2", req_id, "10167", "Delayed", ""]);
                    send(&mut stream, &["1", "6", req_id, "66", "192.80", "5", "0"]);
                    send(&mut stream, &["1", "6", req_id, "67", "192.85", "5", "0"]);
                    send(&mut stream, &["1", "6", req_id, "68", "192.83", "5", "0"]);
                    send(&mut stream, &["46", "6", req_id, "88", "1797614209"]);
                } else {
                    send(&mut stream, &["57", "1", req_id]);
                }
            }
            // PLACE_ORDER
            "3" => {
                let order_id: i32 = fields[1].parse().unwrap_or(0);
                let symbol = fields[4].to_owned();
                let action = fields[16].to_owned();
                let qty = fields[17].to_owned();
                let order_type = fields[18].to_owned();
                let lmt_price = fields[19].to_owned();
                let aux_price = fields[20].to_owned();
                let tif = fields[21].to_owned();
                let account = fields[23].to_owned();
                let order_ref = fields[26].to_owned();
                let what_if = fields.get(81).copied() == Some("1");

                let mut guard = lock(&state);
                if guard.read_only && !what_if {
                    send(
                        &mut stream,
                        &[
                            "4",
                            "2",
                            &order_id.to_string(),
                            "321",
                            "Error validating request.-'bN' : cause - The API interface is currently in Read-Only mode.",
                        ],
                    );
                    continue;
                }

                let fake_order = FakeOrder {
                    order_id,
                    symbol,
                    action,
                    qty,
                    order_type,
                    lmt_price,
                    aux_price,
                    tif,
                    account: if account.is_empty() {
                        "DU1234567".to_owned()
                    } else {
                        account
                    },
                    order_ref,
                    status: if what_if {
                        "PreSubmitted".to_owned()
                    } else {
                        "Submitted".to_owned()
                    },
                };
                if !what_if {
                    guard.orders.insert(order_id, fake_order.clone());
                }
                drop(guard);
                send_open_order(&mut stream, &fake_order, what_if);
                if !what_if {
                    send(
                        &mut stream,
                        &[
                            "3",
                            &order_id.to_string(),
                            "Submitted",
                            "0",
                            &fake_order.qty,
                            "0",
                            "9001",
                            "0",
                            "0",
                            "10",
                            "",
                        ],
                    );
                }
            }
            // CANCEL_ORDER
            "4" => {
                let order_id: i32 = fields[2].parse().unwrap_or(0);
                let mut guard = lock(&state);
                if let Some(order) = guard.orders.get_mut(&order_id) {
                    order.status = "Cancelled".to_owned();
                    let qty = order.qty.clone();
                    drop(guard);
                    send(
                        &mut stream,
                        &[
                            "3",
                            &order_id.to_string(),
                            "Cancelled",
                            "0",
                            &qty,
                            "0",
                            "9001",
                            "0",
                            "0",
                            "10",
                            "",
                        ],
                    );
                } else {
                    send(
                        &mut stream,
                        &[
                            "4",
                            "2",
                            &order_id.to_string(),
                            "10147",
                            "OrderId that needs to be cancelled is not found.",
                        ],
                    );
                }
            }
            // REQ_OPEN_ORDERS
            "5" => {
                let orders: Vec<FakeOrder> = lock(&state).orders.values().cloned().collect();
                for order in orders {
                    if order.status != "Cancelled" {
                        send_open_order(&mut stream, &order, false);
                    }
                }
                send(&mut stream, &["53", "1"]);
            }
            // REQ_EXECUTIONS
            "7" => {
                let req_id = fields[2];
                send(
                    &mut stream,
                    &[
                        "11",
                        req_id,
                        "100",
                        "265598",
                        "AAPL",
                        "STK",
                        "",
                        "",
                        "",
                        "",
                        "NASDAQ",
                        "USD",
                        "AAPL",
                        "NMS",
                        "exec-001",
                        "20261218 09:35:00",
                        "DU1234567",
                        "NASDAQ",
                        "BOT",
                        "5",
                        "192.50",
                        "9001",
                        "10",
                        "0",
                        "5",
                        "192.50",
                        "dv-client-1",
                    ],
                );
                send(&mut stream, &["59", "1", "exec-001", "1.00", "USD", ""]);
                send(&mut stream, &["55", "1", req_id]);
            }
            // REQ_POSITIONS
            "61" => {
                send(
                    &mut stream,
                    &[
                        "61",
                        "3",
                        "DU1234567",
                        "265598",
                        "AAPL",
                        "STK",
                        "",
                        "",
                        "",
                        "",
                        "NASDAQ",
                        "USD",
                        "AAPL",
                        "NMS",
                        "10",
                        "180.00",
                    ],
                );
                send(&mut stream, &["62", "1"]);
            }
            // REQ_ACCOUNT_SUMMARY
            "62" => {
                let req_id = fields[2];
                send(
                    &mut stream,
                    &[
                        "63",
                        "1",
                        req_id,
                        "DU1234567",
                        "TotalCashValue",
                        "25000.00",
                        "USD",
                    ],
                );
                send(
                    &mut stream,
                    &[
                        "63",
                        "1",
                        req_id,
                        "DU1234567",
                        "AvailableFunds",
                        "24500.00",
                        "USD",
                    ],
                );
                send(&mut stream, &["64", "1", req_id]);
            }
            _ => {}
        }
    }
}

fn send_open_order(stream: &mut TcpStream, order: &FakeOrder, what_if: bool) {
    let oid = order.order_id.to_string();
    send(
        stream,
        &[
            "5",
            &oid,
            "265598",
            &order.symbol,
            "STK",
            "",
            "",
            "",
            "",
            "SMART",
            "USD",
            &order.symbol,
            "NMS",
            &order.action,
            &order.qty,
            &order.order_type,
            &order.lmt_price,
            &order.aux_price,
            &order.tif,
            "",
            &order.account,
            "",
            "0",
            &order.order_ref,
            "10",
            "9001",
            "0",
            "0",
            "0",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            if what_if { "1" } else { "0" },
            &order.status,
            "1850.00",
            "1850.00",
            "23150.00",
            "1.05",
            "1.00",
            "1.25",
            "USD",
            "",
        ],
    );
}

fn send(stream: &mut TcpStream, fields: &[&str]) {
    if let Ok(frame) = encode_message(fields) {
        let _ = write_raw(stream, &frame);
    }
}
