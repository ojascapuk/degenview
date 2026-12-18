use std::time::Duration;

use degenview_ibkr_wire::types::{Contract, OrderRequest};

use super::fake::FakeGateway;
use super::{GatewayEvent, IbkrClient, IbkrEndpoint, IbkrNetError, is_loopback_host};

#[test]
fn non_loopback_hosts_are_refused_before_connecting() {
    assert!(is_loopback_host("127.0.0.1"));
    assert!(is_loopback_host("localhost"));
    assert!(is_loopback_host("::1"));
    assert!(!is_loopback_host("192.168.1.50"));
    assert!(!is_loopback_host("gateway.example.com"));

    let err = IbkrClient::connect(
        IbkrEndpoint {
            host: "192.168.1.50".to_owned(),
            port: 4002,
            client_id: 1,
        },
        super::IbkrConfig::parse("{}").unwrap(),
    )
    .err()
    .expect("must refuse remote host");
    assert!(matches!(err, IbkrNetError::NonLoopbackHost(_)));
}

#[test]
fn connects_searches_reads_bars_quotes_and_trades_against_fake_gateway() {
    let gw = FakeGateway::start();
    let client = IbkrClient::connect(
        IbkrEndpoint::localhost(gw.port, 10),
        super::IbkrConfig::parse("{}").unwrap(),
    )
    .expect("handshake and startApi");

    assert!(client.is_connected());
    assert_eq!(client.accounts(), ["DU1234567"]);
    assert_eq!(client.next_order_id(), 100);
    let matches = client.matching_symbols("aapl").unwrap();
    {
        let state = degenview_market_core::lock::lock(&gw.state);
        assert!(
            !state.premature_request,
            "client sent an API request before startApi was accepted"
        );
        assert!(
            state.saw_market_data_type,
            "client did not send REQ_MARKET_DATA_TYPE after handshake"
        );
    }

    assert_eq!(matches.len(), 1);
    assert_eq!(matches[0].symbol, "AAPL");
    assert_eq!(matches[0].con_id, 265598);

    let contract = Contract::us_stock("AAPL");
    let details = client.contract_details(&contract).unwrap();
    assert_eq!(details[0].min_tick, 0.01);
    assert_eq!(details[0].long_name, "APPLE INC");

    degenview_market_core::lock::lock(&gw.state).split_history = true;
    let bars = client
        .historical_bars(&contract, "", "2 D", "1 day", "TRADES", true)
        .unwrap();
    assert_eq!(bars.len(), 2);
    assert_eq!(bars[1].close, 192.75);

    let quote = client.snapshot_quote(&contract).unwrap();
    assert_eq!(quote.bid, Some(192.70));
    assert_eq!(quote.ask, Some(192.75));
    assert_eq!(quote.last, Some(192.73));

    client.watch_prices("AAPL").unwrap();
    client.watch_prices("AAPL").unwrap();
    // The snapshot reply is a barrier after the streaming updates.
    client.snapshot_quote(&contract).unwrap();
    let (tick, trade) = client.prices("AAPL").unwrap();
    assert_eq!((tick.bid, tick.ask), (Some(192.80), Some(192.85)));
    assert_eq!(trade, Some((1797614209000, 192.83)));
    assert_eq!(super::lock(&client.shared.router).prices.len(), 1);

    // What-if consumes an order ID and does not create a working order.
    let draft = OrderRequest {
        action: "BUY".to_owned(),
        order_type: "LMT".to_owned(),
        total_quantity: "10".to_owned(),
        lmt_price: Some("185.00".to_owned()),
        aux_price: None,
        tif: "DAY".to_owned(),
        account: "DU1234567".to_owned(),
        order_ref: "dv-preview-1".to_owned(),
        what_if: false,
        transmit: true,
        outside_rth: false,
    };
    let preview = client.what_if_order(&contract, &draft).unwrap();
    assert_eq!(preview.commission, Some(1.05));
    assert_eq!(preview.init_margin_change.as_deref(), Some("1850.00"));
    assert_eq!(client.next_order_id(), 101);
    assert!(client.open_orders().unwrap().is_empty());

    // Real order -> edit in place -> cancel
    let events = client.subscribe_events();
    let placed_id = client.place_order(&contract, &draft).unwrap();
    assert_eq!(placed_id, 101);
    assert_eq!(client.next_order_id(), 102);

    let open = client.open_orders().unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].order_ref, "dv-preview-1");
    assert_eq!(open[0].lmt_price.as_deref(), Some("185.00"));

    let mut amended = draft.clone();
    amended.lmt_price = Some("186.00".to_owned());
    client
        .place_order_with_id(placed_id, &contract, &amended)
        .unwrap();
    let open = client.open_orders().unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].lmt_price.as_deref(), Some("186.00"));

    client.cancel_order(placed_id).unwrap();
    let mut saw_cancelled = false;
    for _ in 0..20 {
        if let Ok(GatewayEvent::OrderStatus(st)) = events.recv_timeout(Duration::from_secs(1))
            && st.order_id == placed_id
            && st.status == "Cancelled"
        {
            saw_cancelled = true;
            break;
        }
    }
    assert!(saw_cancelled, "expected Cancelled OrderStatus event");
    assert!(client.open_orders().unwrap().is_empty());

    let summary = client.account_summary().unwrap();
    assert!(
        summary
            .iter()
            .any(|row| row.tag == "TotalCashValue" && row.value == "25000.00")
    );
    let positions = client.positions().unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].position, "10");

    let (execs, comms) = client.executions("DU1234567").unwrap();
    assert_eq!(execs.len(), 1);
    assert_eq!(comms.len(), 1);
    assert_eq!(comms[0].commission, 1.00);
}

#[test]
fn pacing_errors_propagate_from_gateway() {
    let gw = FakeGateway::start();
    degenview_market_core::lock::lock(&gw.state).pacing_error_on_history = true;
    let client = IbkrClient::connect(
        IbkrEndpoint::localhost(gw.port, 11),
        super::IbkrConfig::parse("{}").unwrap(),
    )
    .unwrap();
    let err = client
        .historical_bars(
            &Contract::us_stock("AAPL"),
            "",
            "1 D",
            "1 hour",
            "TRADES",
            true,
        )
        .unwrap_err();
    assert!(matches!(err, IbkrNetError::Gateway { code: 162, .. }));
}

#[test]
fn connectivity_loss_and_malformed_frames_fail_historical_requests_fast() {
    let gw = FakeGateway::start();
    degenview_market_core::lock::lock(&gw.state).connectivity_loss_on_history = true;
    let client = IbkrClient::connect(
        IbkrEndpoint::localhost(gw.port, 11),
        super::IbkrConfig::parse("{}").unwrap(),
    )
    .unwrap();
    let started = std::time::Instant::now();
    let err = client
        .historical_bars(
            &Contract::us_stock("AAPL"),
            "",
            "1 D",
            "1 hour",
            "TRADES",
            true,
        )
        .unwrap_err();
    assert!(matches!(err, IbkrNetError::Gateway { code: 1100, .. }));
    assert!(started.elapsed() < Duration::from_secs(2));

    let gw2 = FakeGateway::start();
    degenview_market_core::lock::lock(&gw2.state).malformed_history_frame = true;
    let client2 = IbkrClient::connect(
        IbkrEndpoint::localhost(gw2.port, 12),
        super::IbkrConfig::parse("{}").unwrap(),
    )
    .unwrap();
    let started = std::time::Instant::now();
    let err = client2
        .historical_bars(
            &Contract::us_stock("AAPL"),
            "",
            "1 D",
            "1 hour",
            "TRADES",
            true,
        )
        .unwrap_err();
    assert!(
        matches!(err, IbkrNetError::Gateway { code: -1, ref message } if message.contains("wire decode error")),
        "unexpected error: {err:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn config_merges_partial_overrides_and_rejects_invalid_settings() {
    use super::IbkrConfig;
    let cfg = IbkrConfig::parse(
        r#"{"history_secs":120,"market_data_type":1,"history":{"five_minute_days":3}}"#,
    )
    .unwrap();
    assert_eq!(cfg.history_secs, 120);
    assert_eq!(cfg.market_data_type, 1);
    assert_eq!(cfg.history.five_minute_days, 3);
    assert_eq!(cfg.history.minute_days, 1);
    for bad in [
        r#"{"search_secs":0}"#,
        r#"{"history":{"max_pages":0}}"#,
        r#"{"history":{"typo":1}}"#,
        r#"{"market_data_type":9}"#,
    ] {
        assert!(IbkrConfig::parse(bad).is_err());
    }
}

#[test]
fn us_history_farm_outage_spares_accounts_and_recovers_on_its_own_status() {
    use super::{GatewayError, Incoming, dispatch_incoming};
    let gw = FakeGateway::start();
    let config = super::IbkrConfig::parse(r#"{"pacing_requests":2}"#).unwrap();
    let client = IbkrClient::connect(IbkrEndpoint::localhost(gw.port, 11), config).unwrap();
    let bars = || {
        client.historical_bars(
            &Contract::us_stock("TSLA"),
            "",
            "1 D",
            "5 mins",
            "TRADES",
            true,
        )
    };
    let status = |code, farm: &str| {
        dispatch_incoming(
            Incoming::Error(GatewayError {
                req_id: -1,
                code,
                message: format!("farm:{farm}"),
            }),
            &client.shared,
        )
    };
    client.account_summary().unwrap();
    status(2105, "ushmds");
    status(2106, "apachmds");
    assert!(matches!(
        bars(),
        Err(IbkrNetError::Gateway { code: 2105, .. })
    ));
    assert!(!client.account_summary().unwrap().is_empty());
    status(2107, "ushmds");
    assert_eq!(bars().unwrap().len(), 2);
    status(1100, "");
    assert!(matches!(
        bars(),
        Err(IbkrNetError::Gateway { code: 1100, .. })
    ));
    status(1102, "");
    status(2106, "ushmds");
    assert_eq!(bars().unwrap().len(), 2);
    // A third minute-bar request is outside the small-bar quota.
    assert_eq!(bars().unwrap().len(), 2);
}

#[test]
fn history_timeout_cancels_only_that_request_and_ignores_late_bars() {
    use degenview_market_core::lock::lock;
    let gw = FakeGateway::start();
    lock(&gw.state).hold_history = true;
    let cfg = super::IbkrConfig::parse(r#"{"history_secs":1}"#).unwrap();
    let client = IbkrClient::connect(IbkrEndpoint::localhost(gw.port, 11), cfg).unwrap();
    let bars = || {
        client.historical_bars(
            &Contract::us_stock("TSLA"),
            "",
            "1 D",
            "5 mins",
            "TRADES",
            true,
        )
    };
    assert!(matches!(bars(), Err(IbkrNetError::Timeout(_))));
    assert!(lock(&client.shared.router).historical.is_empty());
    client.account_summary().unwrap();
    assert_eq!(lock(&gw.state).cancelled_history, Some(1));
    assert_eq!(bars().unwrap().len(), 2);
}

#[test]
#[ignore = "read-only local Gateway diagnostic, requires DEGENVIEW_IBKR_PORT"]
fn live_ibkr_history() {
    let port = std::env::var("DEGENVIEW_IBKR_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let config = super::IbkrConfig::get().unwrap();
    let mut failures = 0;
    for mode in [3, 1] {
        let client = IbkrClient::connect(
            IbkrEndpoint::localhost(port, config.market_client_id + mode),
            super::IbkrConfig {
                market_data_type: mode,
                ..config
            },
        )
        .unwrap();
        for (symbol, duration, size) in [
            ("TSLA", "1 D", "5 mins"),
            ("AAPL", "1 D", "5 mins"),
            ("TSLA", "5 D", "5 mins"),
            ("TSLA", "1 M", "5 mins"),
            ("TSLA", "1 Y", "1 day"),
            ("TSLA", "5 W", "5 mins"),
        ] {
            let id = client
                .shared
                .next_req_id
                .load(std::sync::atomic::Ordering::Relaxed);
            let start = std::time::Instant::now();
            let result = client.historical_bars(
                &Contract::us_stock(symbol),
                "",
                duration,
                size,
                "TRADES",
                true,
            );
            eprintln!(
                "mode={mode} request={id} {symbol} {duration} {size} {:?} {:?}",
                start.elapsed(),
                result.as_ref().map(Vec::len)
            );
            if !matches!(&result,Ok(bars) if !bars.is_empty()) {
                failures += 1;
            }
            if matches!(
                result,
                Err(IbkrNetError::Gateway {
                    code: 2105 | 1100 | 1300,
                    ..
                }) | Err(IbkrNetError::PacingLimit)
            ) {
                break;
            }
        }
    }
    assert_eq!(failures, 0, "Gateway did not provide all requested history");
}

#[test]
fn simultaneous_history_reads_share_one_request_and_small_bar_limits_are_scoped() {
    use degenview_market_core::lock::lock;
    let gw = FakeGateway::start();
    let cfg = super::IbkrConfig::parse(
        r#"{"pacing_requests":1,"min_request_interval_ms":1,"queue_secs":1}"#,
    )
    .unwrap();
    let client = IbkrClient::connect(IbkrEndpoint::localhost(gw.port, 11), cfg).unwrap();
    let ask = |symbol: &str, size: &str| {
        client.historical_bars(&Contract::us_stock(symbol), "", "1 D", size, "TRADES", true)
    };
    std::thread::scope(|scope| {
        let first = scope.spawn(|| ask("TSLA", "5 mins").unwrap());
        assert_eq!(ask("TSLA", "5 mins").unwrap(), first.join().unwrap());
    });
    assert_eq!(lock(&gw.state).history_requests, 1);
    ask("TSLA", "15 secs").unwrap();
    assert!(matches!(
        ask("AAPL", "15 secs"),
        Err(IbkrNetError::PacingLimit)
    ));
    ask("AAPL", "5 mins").unwrap();
    ask("MSFT", "1 min").unwrap();
    assert_eq!(lock(&gw.state).history_requests, 4);
}

#[test]
fn streaming_updates_replace_the_forming_bar_without_another_history_call() {
    use degenview_market_core::lock::lock;
    let gw = FakeGateway::start();
    let cfg = super::IbkrConfig::parse(r#"{"market_data_type":1}"#).unwrap();
    let client = IbkrClient::connect(IbkrEndpoint::localhost(gw.port, 11), cfg).unwrap();
    let events = client.subscribe_events();
    let ask = || {
        client
            .historical_bars(
                &Contract::us_stock("TSLA"),
                "",
                "1 D",
                "5 mins",
                "TRADES",
                true,
            )
            .unwrap()
    };
    assert_eq!(ask().last().unwrap().close, 192.75);
    assert!(matches!(
        events.recv_timeout(Duration::from_secs(2)),
        Ok(GatewayEvent::HistoricalBar { .. })
    ));
    let bars = ask();
    assert_eq!(bars.len(), 2);
    assert_eq!(bars.last().unwrap().close, 192.88);
    assert_eq!(lock(&gw.state).history_requests, 1);
}

#[test]
#[ignore = "read-only live IBKR stream check during US trading hours, requires DEGENVIEW_IBKR_PORT"]
fn live_ibkr_subscription() {
    let port = std::env::var("DEGENVIEW_IBKR_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let cfg = super::IbkrConfig::get().unwrap();
    let client = IbkrClient::connect(
        IbkrEndpoint::localhost(port, cfg.market_client_id + 2),
        super::IbkrConfig {
            market_data_type: 1,
            streaming: true,
            ..cfg
        },
    )
    .unwrap();
    let events = client.subscribe_events();
    let ask = || {
        client
            .historical_bars(
                &Contract::us_stock("TSLA"),
                "",
                "1 D",
                "5 mins",
                "TRADES",
                true,
            )
            .unwrap()
    };
    let initial = ask();
    assert!(!initial.is_empty());
    let deadline = std::time::Instant::now() + Duration::from_secs(25);
    loop {
        match events
            .recv_timeout(deadline.saturating_duration_since(std::time::Instant::now()))
            .expect("no streaming bar received")
        {
            GatewayEvent::HistoricalBar { req_id, bar } => {
                let updated = ask();
                assert!(updated.last().unwrap().time_ms >= bar.time_ms);
                let router = degenview_market_core::lock::lock(&client.shared.router);
                assert_eq!(router.streams.len(), 1);
                assert!(router.streams.contains_key(&req_id));
                drop(router);
                eprintln!(
                    "stream request {req_id} delivered bar at {} UTC epoch ms, received at {}",
                    bar.time_ms,
                    crate::clock::now_ms()
                );
                break;
            }
            GatewayEvent::Error(error) => eprintln!("Gateway status {}", error.code),
            _ => {}
        }
    }
}
