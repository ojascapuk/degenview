use super::Ibkr;
use crate::error::ErrorKind;
use crate::ports::fakes::Rig;
use crate::ports::ibkr::{IbkrPortError, IbkrTick};
use crate::venue::Venue;
use crate::venue::candles::CandleRequest;
use crate::venue::quotes::QuoteRequest;
use degenview_ibkr_wire::types::{Bar, SymbolMatch};
use degenview_market_core::exchange::Market;
use degenview_market_core::{DataSource, Timeframe, VenueSymbol};

#[test]
fn unconfigured_gateway_reports_missing_key_for_candles_search_and_quotes() {
    let rig = Rig::new();
    let venue = Ibkr::new(&rig.context());
    let sym = VenueSymbol::new(DataSource::Ibkr, "AAPL");

    let candle_err = venue
        .candles()
        .fetch(&CandleRequest::latest(&sym, Timeframe::DAY_1, 5))
        .unwrap_err();
    assert_eq!(candle_err.kind, ErrorKind::MissingKey);

    let search_err = venue.search().search_tickers("AAPL").unwrap_err();
    assert_eq!(search_err.kind, ErrorKind::MissingKey);

    let quotes = venue
        .quotes()
        .expect("ibkr serves quotes")
        .fetch_quotes(
            Market::Spot,
            &[QuoteRequest::plain(DataSource::Ibkr, "AAPL")],
        )
        .expect("quotes outcome");
    assert_eq!(quotes.outcome.failed.len(), 1);
    assert_eq!(quotes.outcome.failed[0].1.kind, ErrorKind::MissingKey);
}

#[test]
fn historical_bars_normalize_and_filter_between_ranges() {
    let rig = Rig::new();
    rig.ibkr.set_configured(true);
    rig.ibkr.set_bars(
        "AAPL",
        Ok(vec![
            Bar {
                time_ms: 1_730_678_400_000, // 2024-11-04 UTC
                open: 220.0,
                high: 225.0,
                low: 219.0,
                close: 224.0,
                volume: 10_000.0,
            },
            Bar {
                time_ms: 1_730_764_800_000, // 2024-11-05 UTC
                open: 224.0,
                high: 228.0,
                low: 223.0,
                close: 227.5,
                volume: 12_500.0,
            },
            Bar {
                time_ms: 1_730_851_200_000, // 2024-11-06 UTC
                open: 228.0,
                high: 230.0,
                low: 226.0,
                close: 229.0,
                volume: 15_000.0,
            },
        ]),
    );
    let venue = Ibkr::new(&rig.context());
    let sym = VenueSymbol::new(DataSource::Ibkr, "aapl");

    let all = venue
        .candles()
        .fetch(&CandleRequest::latest(&sym, Timeframe::DAY_1, 10))
        .expect("latest bars");
    assert_eq!(all.len(), 3);
    assert_eq!(all[0].open, 220.0);
    assert_eq!(all[2].close, 229.0);

    let ranged = venue
        .candles()
        .fetch(&CandleRequest::between(
            &sym,
            Timeframe::DAY_1,
            1_730_764_800_000,
            1_730_851_200_000,
            10,
        ))
        .expect("between range");
    assert_eq!(ranged.len(), 1);
    assert_eq!(ranged[0].open_time, 1_730_764_800_000);
}

#[test]
fn search_filters_stocks_and_quotes_map_ticks() {
    let rig = Rig::new();
    rig.ibkr.set_configured(true);
    rig.ibkr.set_symbols(vec![
        SymbolMatch {
            con_id: 265598,
            symbol: "AAPL".to_owned(),
            sec_type: "STK".to_owned(),
            primary_exchange: "NASDAQ".to_owned(),
            currency: "USD".to_owned(),
            description: "APPLE INC".to_owned(),
            derivative_sec_types: Vec::new(),
        },
        SymbolMatch {
            con_id: 999,
            symbol: "AAPL OPT".to_owned(),
            sec_type: "OPT".to_owned(),
            ..Default::default()
        },
    ]);
    rig.ibkr.set_tick(
        "AAPL",
        Ok(IbkrTick {
            bid: Some(229.5),
            ask: Some(229.7),
            last: Some(229.6),
            close: Some(225.0),
        }),
    );
    rig.ibkr
        .set_tick("BAD", Err(IbkrPortError::UnknownSymbol("BAD".to_owned())));

    let venue = Ibkr::new(&rig.context());
    let found = venue.search().search_tickers("aapl").expect("search hits");
    assert_eq!(found.hits.len(), 1);
    assert_eq!(found.hits[0].full_symbol, "AAPL");
    assert_eq!(found.hits[0].symbol, "AAPL — APPLE INC");

    let fetched = venue
        .quotes()
        .unwrap()
        .fetch_quotes(
            Market::Spot,
            &[
                QuoteRequest::plain(DataSource::Ibkr, "AAPL"),
                QuoteRequest::plain(DataSource::Ibkr, "BAD"),
            ],
        )
        .expect("quotes");
    assert_eq!(fetched.outcome.quotes["AAPL"].price, 229.6);
    assert_eq!(
        fetched.outcome.quotes["AAPL"].previous_day_price,
        Some(225.0)
    );
    assert!(fetched.outcome.rejected.contains("BAD"));
}

#[test]
fn intraday_durations_are_clamped_and_search_prefers_usd_listing() {
    let rig = Rig::new();
    rig.ibkr.set_configured(true);
    rig.ibkr.set_bars("AAPL", Ok(Vec::new()));
    rig.ibkr.set_symbols(vec![
        SymbolMatch {
            con_id: 1,
            symbol: "AAPL".to_owned(),
            sec_type: "STK".to_owned(),
            primary_exchange: "MEXI".to_owned(),
            currency: "MXN".to_owned(),
            description: "APPLE INC (MEX)".to_owned(),
            derivative_sec_types: Vec::new(),
        },
        SymbolMatch {
            con_id: 265598,
            symbol: "AAPL".to_owned(),
            sec_type: "STK".to_owned(),
            primary_exchange: "NASDAQ".to_owned(),
            currency: "USD".to_owned(),
            description: "APPLE INC".to_owned(),
            derivative_sec_types: Vec::new(),
        },
    ]);

    let venue = Ibkr::new(&rig.context());
    let sym = VenueSymbol::new(DataSource::Ibkr, "AAPL");
    for tf in [
        Timeframe::MINUTE_1,
        Timeframe::MINUTE_15,
        Timeframe::MINUTE_30,
        Timeframe::HOUR_1,
    ] {
        venue
            .candles()
            .fetch(&CandleRequest::latest(&sym, tf, 500))
            .expect("empty bars ok");
    }
    venue
        .candles()
        .fetch(&CandleRequest::latest(&sym, Timeframe::DAY_1, 3000))
        .expect("empty bars ok");

    let asked = rig.ibkr.asked_bars();
    assert_eq!((asked[0].2.as_str(), asked[0].3.as_str()), ("1 D", "1 min"));
    assert_eq!(
        (asked[1].2.as_str(), asked[1].3.as_str()),
        ("14 D", "15 mins")
    );
    assert_eq!(
        (asked[2].2.as_str(), asked[2].3.as_str()),
        ("30 D", "30 mins")
    );
    assert_eq!(
        (asked[3].2.as_str(), asked[3].3.as_str()),
        ("30 D", "30 mins")
    );
    assert_eq!((asked[4].2.as_str(), asked[4].3.as_str()), ("1 Y", "1 day"));

    let found = venue.search().search_tickers("AAPL").expect("search");
    assert_eq!(found.hits.len(), 1);
    assert_eq!(found.hits[0].symbol, "AAPL — APPLE INC");
}

#[test]
fn history_pages_retry_smaller_and_stop_at_the_exclusive_cursor() {
    use crate::venue::candles::CandleSource;
    use degenview_market_core::lock::lock;
    let rig = Rig::new();
    rig.ibkr.set_configured(true);
    let venue = Ibkr::new(&rig.context());
    let sym = VenueSymbol::new(DataSource::Ibkr, "TSLA");
    let bar = |minute: i64| Bar {
        time_ms: 1_730_730_600_000 + minute * 60_000,
        open: 2.0,
        high: 3.0,
        low: 1.0,
        close: 2.0,
        volume: 1.0,
    };
    let request = CandleRequest::latest(&sym, Timeframe::MINUTE_5, 500);
    lock(&rig.ibkr.pages).extend([
        Err(IbkrPortError::HistoryTimeout(90)),
        Ok(vec![bar(15), bar(10)]),
        Ok(vec![bar(5), bar(10)]),
        Ok(vec![bar(5)]),
    ]);
    let candles = venue.fetch_candles(&request).unwrap();
    assert_eq!(
        candles.iter().map(|c| c.open_time).collect::<Vec<_>>(),
        [bar(5).time_ms, bar(10).time_ms, bar(15).time_ms]
    );
    let asked = rig.ibkr.asked_bars();
    assert_eq!(asked.len(), 4);
    assert_eq!(asked[0].2, "5 D");
    assert_eq!(asked[1].2, "3 D");
    assert!(asked[1].1.is_empty());
    assert!(asked[3].1 < asked[2].1);
    lock(&rig.ibkr.pages).extend([Ok(vec![bar(10)]), Err(IbkrPortError::Permission)]);
    assert_eq!(venue.fetch_page(&request).unwrap().len(), 1);
    assert_eq!(
        venue.fetch_candles(&request).unwrap_err().kind,
        ErrorKind::NotInPlan
    );
    assert_eq!(rig.ibkr.asked_bars().len(), 6);
}
