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
        .fetch_quotes(Market::Spot, &[QuoteRequest::plain(DataSource::Ibkr, "AAPL")])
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
