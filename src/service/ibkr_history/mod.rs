//! IBKR's disposable, local-only candle archive. All calls run on market workers.
//! A cached preview is a separate output from a successful market-data read.
#[cfg(test)]
mod tests;

use super::net::ibkr::IbkrConfig;
use crate::store::candle_archive::{CandleArchiveStore, SeriesKey, Span as Coverage};
use degenview_market::candles::normalize;
use degenview_market::error::{ErrorKind, ProviderError};
use degenview_market::venue::candles::{CandleRequest, Span};
use degenview_market_core::lock::lock;
use degenview_market_core::{DataSource, Kline, TimeUnit, Timeframe, VenueSymbol};
use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

// A disk read alone never establishes that this session has current prices.
#[derive(Clone, Copy)]
struct Verified {
    latest: i64,
    full: i64,
}

static VERIFIED: LazyLock<Mutex<HashMap<SeriesKey, Verified>>> = LazyLock::new(Mutex::default);

const DAY: i64 = 86_400_000;
static STORE: LazyLock<Mutex<Option<CandleArchiveStore>>> = LazyLock::new(Mutex::default);

fn with_store<T>(work: impl FnOnce(&mut CandleArchiveStore) -> rusqlite::Result<T>) -> Option<T> {
    let mut store = lock(&STORE);
    if store.is_none() {
        #[cfg(not(test))]
        {
            let dir = crate::paths::data_dir()?;
            std::fs::create_dir_all(&dir).ok()?;
            *store = CandleArchiveStore::open(&dir.join("ibkr-cache.sqlite")).ok();
        }
        #[cfg(test)]
        {
            *store = CandleArchiveStore::in_memory().ok();
        }
    }
    work(store.as_mut()?).ok()
}

fn series(symbol: &VenueSymbol, length: Timeframe, cfg: IbkrConfig) -> SeriesKey {
    // The venue currently resolves only SMART USD stocks, by ticker.
    SeriesKey {
        source: DataSource::Ibkr,
        length,
        symbol: format!(
            "STK:SMART:USD:{}:{:?}:{}:{}:{}",
            symbol.as_str(),
            symbol.session(),
            cfg.history.what_to_show.wire_name(),
            cfg.history.regular_hours,
            cfg.market_data_type
        ),
    }
}

fn cutoff(cfg: IbkrConfig, tf: Timeframe, now: i64) -> i64 {
    let r = cfg.cache.retention_days;
    let days = match (tf.unit(), tf.count()) {
        (TimeUnit::Second, _) | (TimeUnit::Minute, 1..=4) => r.minute,
        (TimeUnit::Minute, 5..=14) => r.five,
        (TimeUnit::Minute, 15..=29) => r.quarter,
        (TimeUnit::Minute, _) => r.half,
        (TimeUnit::Hour, _) => r.hour,
        (TimeUnit::Day, _) => r.day,
        _ => r.week,
    };
    now - i64::from(days) * DAY
}

pub fn preview(symbol: &VenueSymbol, tf: Timeframe, limit: usize) -> Vec<Kline> {
    let Ok(cfg) = IbkrConfig::get() else {
        return vec![];
    };
    if !cfg.cache.enabled || !cfg.cache.allow_offline_charts {
        return vec![];
    }
    let now = crate::clock::now_ms();
    let key = series(symbol, tf, cfg);
    with_store(|db| {
        let Some(span) = db.coverage(&key)? else {
            return Ok(vec![]);
        };
        db.candles(
            &key,
            span.start_ms.max(cutoff(cfg, tf, now)),
            span.end_ms.min(now + 1),
            limit.min(cfg.cache.initial_bars),
        )
    })
    .unwrap_or_default()
}

pub fn fetch(
    request: &CandleRequest<'_>,
    chart: bool,
    fetch: impl Fn(&CandleRequest<'_>) -> Result<Vec<Kline>, ProviderError>,
) -> Result<Vec<Kline>, ProviderError> {
    let cfg = IbkrConfig::get().map_err(|e| ProviderError::refused(DataSource::Ibkr, e))?;
    if matches!(request.span, Span::Latest(_))
        && super::wiring::ibkr::configured_endpoint().is_none()
    {
        return Err(ProviderError::new(DataSource::Ibkr, ErrorKind::MissingKey));
    }
    let result = read(request, chart, cfg, crate::clock::now_ms(), fetch);
    if chart
        && result.is_ok()
        && matches!(request.span, Span::Latest(_))
        && cfg.streaming
        && matches!(cfg.market_data_type, 1 | 3)
    {
        super::wiring::ibkr::market().watch_prices(request.symbol.as_str());
    }
    result
}

fn read(
    request: &CandleRequest<'_>,
    chart: bool,
    cfg: IbkrConfig,
    now: i64,
    fetch: impl Fn(&CandleRequest<'_>) -> Result<Vec<Kline>, ProviderError>,
) -> Result<Vec<Kline>, ProviderError> {
    let mut req = *request;
    let c = cfg.cache;
    let tf = req.timeframe;
    if chart {
        match &mut req.span {
            Span::Latest(n) => *n = c.initial_bars.min(*n),
            Span::Between { max, .. } => *max = c.page_bars.min(*max),
        }
    }
    let limit = req.span.count();
    if limit == 0 {
        return Ok(vec![]);
    }
    if !c.enabled {
        return fetch(&req);
    }
    let key = series(req.symbol, tf, cfg);
    let (start, stop, latest) = match req.span {
        Span::Latest(_) => (0, now, true),
        Span::Between {
            start_ms, end_ms, ..
        } => (start_ms, end_ms, false),
    };
    let since = cutoff(cfg, tf, now);
    let (span, held) = with_store(|db| {
        let span = db.coverage(&key)?;
        let held = if let Some(range) = span {
            db.candles(
                &key,
                start.max(since).max(range.start_ms),
                stop.min(range.end_ms),
                limit,
            )?
        } else {
            vec![]
        };
        Ok((span, held))
    })
    .unwrap_or_default();
    let refresh = if cfg.streams() && tf.is_intraday() {
        cfg.stream_refresh_secs
    } else {
        cfg.refresh_secs
    };
    let verified = lock(&VERIFIED).get(&key).copied();
    let mut query = req;
    if let Some(range) = span
        && !held.is_empty()
    {
        if latest && range.end_ms <= now {
            let age = now - range.end_ms;
            let refresh = held
                .last()
                .and_then(|last| super::ibkr_rollover(req.symbol, tf, last))
                .map_or(refresh, |early| refresh.min(early.as_secs()));
            if age < refresh as i64 * 1000
                && verified.is_some_and(|v| v.latest == range.end_ms)
                && (chart || held.len() == limit)
            {
                return Ok(held);
            }
            let full_age = now - verified.map_or(range.end_ms, |v| v.full);
            if full_age < c.revalidate_hours as i64 * 3_600_000 && (chart || held.len() == limit) {
                // Cover all elapsed buckets plus the forming bar and a correction overlap.
                let elapsed = age / tf.nominal_ms().max(1);
                query.span = Span::Latest(limit.min(c.refresh_overlap_bars + elapsed as usize + 1));
            }
        } else if !latest
            && stop <= range.end_ms
            && (held.len() == limit || start >= range.start_ms.max(since))
        {
            return Ok(held);
        } else if !latest && stop <= range.end_ms && chart {
            // Return the cached prefix first. The next scroll starts at its oldest open.
            return Ok(held);
        }
    }
    let mut fresh = normalize(fetch(&query).inspect_err(|_| {
        if latest {
            lock(&VERIFIED).remove(&key);
        }
    })?);
    if fresh.is_empty() && latest && !held.is_empty() {
        return Err(ProviderError::new(DataSource::Ibkr, ErrorKind::NoData));
    }
    if latest
        && query.span != req.span
        && let (Some(first), Some(last)) = (fresh.first(), held.last())
        && first.open_time > last.open_time
    {
        // No overlap after a gap. Never splice two disconnected runs into one chart.
        fresh = normalize(fetch(&req)?);
    }
    if latest
        && !held.is_empty()
        && fresh.last().map(|b| b.open_time) < held.last().map(|b| b.open_time)
    {
        // A delayed or out-of-order response must not roll the chart back.
        return Err(ProviderError::new(DataSource::Ibkr, ErrorKind::NoData));
    }
    let Some(first) = fresh.first() else {
        return Ok(fresh);
    };
    let from = first.open_time;
    if from < stop && stop > since {
        let covered = Coverage {
            start_ms: from,
            end_ms: stop.min(now),
        };
        with_store(|db| {
            db.store_cache(&key, &fresh, covered, latest)?;
            db.trim_cache(
                &key,
                since,
                c.max_bars_per_series,
                c.max_size_mb as u64 * 1024 * 1024,
            )
        });
    }
    if latest {
        let mut times = lock(&VERIFIED);
        let full = if query.span == req.span {
            now
        } else {
            verified.map_or(now, |v| v.full)
        };
        times.retain(|_, stamp| now - stamp.latest < c.revalidate_hours as i64 * 3_600_000);
        times.insert(key, Verified { latest: now, full });
    }
    if latest && held.last().is_some_and(|last| from <= last.open_time) {
        let mut merged = held;
        merged.retain(|bar| bar.open_time < from);
        merged.extend(fresh);
        merged.drain(..merged.len().saturating_sub(limit));
        Ok(merged)
    } else {
        Ok(fresh)
    }
}
