use super::{FIELD_CLIENT_ID, FIELD_HOST, FIELD_PORT, ID, Ibkr, IbkrPaper, PAPER_ID};
use crate::host::broker::{PENDING_KEY, store_journal};
use crate::service::net::ibkr::fake::FakeGateway;
use crate::store::{SharedStore, Store};
use degenview_brokers::model::events::{EventSink, StreamEvent};
use degenview_brokers::model::orders::{EditOutcome, FillFilter, OrderChange};
use degenview_brokers::model::pending::{PendingJournal, PendingSubmission};
use degenview_brokers::{
    AccountId, Broker, BrokerId, ClientOrderId, Credentials, Env, MarketRef, OrderDraft, OrderKind,
    OrderStatus, ProductId, ProductResolution, Side, TimeInForce,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn creds(host: &str, port: u16, client_id: i32) -> Credentials {
    Credentials::new()
        .with(FIELD_HOST, host)
        .with(FIELD_PORT, port.to_string())
        .with(FIELD_CLIENT_ID, client_id.to_string())
}

#[test]
fn non_loopback_and_opposite_mode_ports_are_refused() {
    let env = Env::default();
    assert!(
        IbkrPaper
            .connect(&creds("192.168.1.50", 4002, 10), &env)
            .is_err()
    );
    assert!(IbkrPaper.connect(&creds("127.0.0.1", 4001, 10), &env).is_err());
    assert!(IbkrPaper.connect(&creds("127.0.0.1", 7496, 10), &env).is_err());
    assert!(Ibkr.connect(&creds("127.0.0.1", 4002, 10), &env).is_err());
    assert!(Ibkr.connect(&creds("127.0.0.1", 7497, 10), &env).is_err());
}

#[test]
fn market_resolution_maps_ibkr_tickers_and_refuses_other_sources() {
    assert_eq!(
        IbkrPaper.resolve_market(&MarketRef {
            source: "ibkr".to_owned(),
            symbol: "aapl".to_owned(),
        }),
        ProductResolution::Market(ProductId::new("AAPL"))
    );
    assert_eq!(
        IbkrPaper.resolve_market(&MarketRef {
            source: "alpaca".to_owned(),
            symbol: "AAPL".to_owned(),
        }),
        ProductResolution::OtherSource { expected: "ibkr" }
    );
    assert_eq!(
        IbkrPaper.resolve_market(&MarketRef {
            source: "ibkr".to_owned(),
            symbol: "BTC/USD".to_owned(),
        }),
        ProductResolution::Unrecognised
    );
}

#[test]
fn paper_connection_full_trading_and_journal_round_trip() {
    let gw = FakeGateway::start();
    let conn = IbkrPaper
        .connect(&creds("127.0.0.1", gw.port, 10), &Env::default())
        .expect("connect to fake gateway");
    assert_eq!(conn.broker(), PAPER_ID);
    assert_ne!(Ibkr.descriptor().id, PAPER_ID);
    assert_eq!(conn.session().accounts[0].id.as_str(), "DU1234567");

    let spec = conn.product(&ProductId::new("AAPL")).expect("product spec");
    assert_eq!(spec.base, "AAPL");
    assert_eq!(spec.quote, "USD");
    assert!(conn.capabilities(&spec).native_edit);

    let quote = conn.quote(&ProductId::new("AAPL")).expect("quote");
    assert!(quote.bid.is_some());

    let balances = conn.balances().expect("balances");
    assert!(balances.iter().any(|b| b.asset == "USD"));
    assert!(balances.iter().any(|b| b.asset == "AAPL"));

    struct Sink(Mutex<Vec<StreamEvent>>);
    impl EventSink for Sink {
        fn event(&self, event: StreamEvent) {
            self.0.lock().unwrap().push(event);
        }
    }
    let sink = Arc::new(Sink(Mutex::new(Vec::new())));
    let mut handle = conn.open_stream(sink.clone()).expect("open_stream");

    let draft = OrderDraft {
        product: ProductId::new("AAPL"),
        side: Side::Buy,
        kind: OrderKind::Limit {
            base_size: "10".parse().unwrap(),
            price: "150".parse().unwrap(),
            tif: TimeInForce::Day,
            post_only: false,
        },
    };
    let preview = conn.preview(&draft).expect("whatIf preview");
    assert!(preview.is_acceptable());
    assert!(preview.fees.is_some());

    let client_id = ClientOrderId::new("cid-ibkr-1");
    let placed = conn.place(&draft, &client_id).expect("place");
    std::thread::sleep(Duration::from_millis(80));
    let found = conn
        .find_by_client_id(&client_id, 0)
        .expect("find_by_client_id")
        .expect("order exists");
    assert_eq!(found.id, placed.order_id);
    assert_eq!(found.status, OrderStatus::Open);

    let change = OrderChange {
        price: Some("155".parse().unwrap()),
        size: Some("12".parse().unwrap()),
        stop_price: None,
    };
    let edit_prev = conn.preview_edit(&found, &change).expect("preview_edit");
    assert!(edit_prev.is_acceptable());
    let amended = conn.amend(&found, &change).expect("amend");
    assert_eq!(amended, EditOutcome::Native);
    let updated = conn.order(&placed.order_id).expect("read updated");
    assert_eq!(updated.limit_price, Some("155".parse().unwrap()));

    let fills = conn.fills(&FillFilter::default(), None).expect("fills");
    assert!(!fills.items.is_empty());

    let cancels = conn
        .cancel(std::slice::from_ref(&placed.order_id))
        .expect("cancel");
    assert_eq!(cancels.len(), 1);

    std::thread::sleep(Duration::from_millis(80));
    assert!(sink.0.lock().unwrap().iter().any(|e| matches!(e, StreamEvent::Connected)));
    handle.stop();

    // Verify StoreStorage DTO persistence works for `ibkr-paper` / `ibkr` (bypassing crates.io BrokerId deserialization).
    let store: SharedStore = Arc::new(Mutex::new(Store::open_in_memory().expect("in-memory store")));
    let submission = PendingSubmission {
        broker: BrokerId::new("ibkr-paper"),
        account: AccountId::new("DU1234567"),
        client_id,
        draft,
        created_ms: 42,
    };
    let journal = store_journal(store.clone());
    journal.record(&submission).expect("record");
    assert_eq!(journal.unresolved(PAPER_ID).expect("reload"), vec![submission]);
    assert!(store.lock().unwrap().setting_strict::<serde_json::Value>(PENDING_KEY).is_ok());
    let _ = ID;
}
