use super::*;

fn candle(open_time: i64, close: f64) -> Kline {
    Kline {
        open_time,
        close_time: open_time + 59_999,
        open: close,
        high: close,
        low: close,
        close,
        volume: 1.,
    }
}

#[test]
fn repeated_reads_use_sqlite_and_a_tail_refresh_repairs_overlap() {
    let cfg =
        IbkrConfig::parse(r#"{"cache":{"initial_bars":8,"page_bars":3,"refresh_overlap_bars":2}}"#)
            .unwrap();
    let now = crate::clock::now_ms();
    let sym = VenueSymbol::new(DataSource::Ibkr, "CACHEA");
    let req = CandleRequest::latest(&sym, Timeframe::MINUTE_1, 500);
    let bars: Vec<_> = (1..=8)
        .rev()
        .map(|m| candle(now - m * 60_000, 10.))
        .collect();
    let first = read(&req, true, cfg, now, |query| {
        assert_eq!(query.span, Span::Latest(8));
        Ok(bars.clone())
    })
    .unwrap();
    assert_eq!(first, bars);
    assert_eq!(
        read(&req, true, cfg, now + 1000, |_| panic!("fresh")).unwrap(),
        bars
    );
    let tail = read(&req, true, cfg, now + 60_000, |query| {
        assert_eq!(query.span, Span::Latest(4));
        Ok(vec![candle(now - 60_000, 11.), candle(now, 12.)])
    })
    .unwrap();
    assert_eq!(tail.len(), 8);
    assert_eq!(tail[6].close, 11.);
    assert_eq!(tail[7].close, 12.);
    let old = CandleRequest::between(&sym, Timeframe::MINUTE_1, 0, now, 500);
    let page = read(&old, true, cfg, now + 70_000, |_| panic!("already stored")).unwrap();
    assert_eq!(page.len(), 3);
    assert_eq!(page.last().unwrap().close, 11.);
    let mut other = cfg;
    other.market_data_type = 1;
    assert_ne!(
        series(&sym, req.timeframe, cfg),
        series(&sym, req.timeframe, other)
    );
    assert_ne!(
        series(&sym, req.timeframe, cfg),
        series(
            &sym.clone()
                .in_session(degenview_market_core::market::session::SessionMode::Extended),
            req.timeframe,
            cfg
        )
    );
    let offline = read(&req, true, cfg, now + 180_000, |_| {
        Err(ProviderError::new(
            DataSource::Ibkr,
            ErrorKind::HistoryOffline,
        ))
    });
    assert_eq!(offline.unwrap_err().kind, ErrorKind::HistoryOffline);
    assert!(!preview(&sym, req.timeframe, 8).is_empty());
}

#[test]
fn a_gap_is_refetched_instead_of_joining_unrelated_bars() {
    let cfg = IbkrConfig::parse("{}").unwrap();
    let now = crate::clock::now_ms();
    let sym = VenueSymbol::new(DataSource::Ibkr, "CACHEB");
    let req = CandleRequest::latest(&sym, Timeframe::MINUTE_1, 500);
    read(&req, true, cfg, now, |_| Ok(vec![candle(now - 60_000, 1.)])).unwrap();
    let results = read(&req, true, cfg, now + 180_000, |query| {
        if query.span.count() < 500 {
            Ok(vec![candle(now + 120_000, 2.)])
        } else {
            Ok(vec![
                candle(now - 60_000, 1.),
                candle(now, 4.),
                candle(now + 120_000, 2.),
            ])
        }
    })
    .unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[1].close, 4.);
}

#[test]
#[ignore = "read-only IB Gateway chart and cache check, requires DEGENVIEW_IBKR_PORT"]
fn live_ibkr_chart_cache() {
    use crate::service::{cache::disk::testing::TempCache, chart_page, fetch_klines_live};
    use std::time::Instant;

    let cfg = IbkrConfig::get().unwrap();
    assert!(cfg.cache.enabled && cfg.cache.allow_offline_charts);
    let sym = VenueSymbol::new(DataSource::Ibkr, "TSLA");
    let tf = Timeframe::MINUTE_5;
    let count = cfg.cache.initial_bars.min(500);
    let started = Instant::now();
    let bars = fetch_klines_live(&sym, tf, count as u32).unwrap().candles;
    assert!(!bars.is_empty() && bars.len() <= count);
    eprintln!(
        "initial chart: {} bars in {:?}",
        bars.len(),
        started.elapsed()
    );

    let now = crate::clock::now_ms();
    let latest = CandleRequest::latest(&sym, tf, count);
    let cached = read(&latest, true, cfg, now, |_| panic!("duplicate download")).unwrap();
    assert_eq!(cached, bars);
    assert_eq!(preview(&sym, tf, count), bars);

    let end = bars[0].open_time;
    let older = CandleRequest::between(&sym, tf, 0, end, cfg.cache.page_bars);
    let mut all = chart_page(&older).unwrap();
    assert!(!all.is_empty() && all.len() <= cfg.cache.page_bars);
    assert!(all.last().unwrap().open_time < end);
    assert_eq!(
        read(&older, true, cfg, now, |_| panic!("repeated older page")).unwrap(),
        all
    );
    eprintln!(
        "older page: {} bars, both repeated reads skipped Gateway",
        all.len()
    );
    all.extend(bars);
    assert!(
        all.windows(2)
            .all(|pair| pair[0].open_time < pair[1].open_time)
    );
    assert!(all.iter().all(|b| b.open_time % tf.nominal_ms() == 0
        && b.low <= b.open.min(b.close)
        && b.high >= b.open.max(b.close)
        && b.volume >= 0.0));
    let key = series(&sym, tf, cfg);
    let temp = TempCache::new();
    std::fs::create_dir_all(temp.path()).unwrap();
    let path = temp.path().join("ibkr-cache.sqlite");
    {
        let mut db = CandleArchiveStore::open(&path).unwrap();
        db.store_cache(
            &key,
            &all,
            Coverage {
                start_ms: all[0].open_time,
                end_ms: now,
            },
            true,
        )
        .unwrap();
    }
    let db = CandleArchiveStore::open(&path).unwrap();
    assert_eq!(db.candles(&key, 0, now, all.len()).unwrap(), all);
    eprintln!(
        "disk reopen verified {} unique bars, newest UTC epoch ms {}",
        all.len(),
        all.last().unwrap().open_time
    );
}
