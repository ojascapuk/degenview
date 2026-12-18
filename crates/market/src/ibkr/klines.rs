//! Historical OHLCV candles from IB Gateway `reqHistoricalData`.

use super::{Ibkr, map_port_error};
use crate::candles::{normalize, plan};
use crate::error::ProviderError;
use crate::venue::candles::{CandleRequest, CandleSource, Span};
use degenview_ibkr_wire::types::Contract;
use degenview_market_core::calendar::civil_from_days;
use degenview_market_core::{DataSource, Kline, TimeUnit, Timeframe};

const DAY_MS: i64 = 86_400_000;

fn ibkr_bar_size(base: Timeframe) -> Result<&'static str, ProviderError> {
    let text = match (base.count(), base.unit()) {
        (1, TimeUnit::Minute) => "1 min",
        (2, TimeUnit::Minute) => "2 mins",
        (3, TimeUnit::Minute) => "3 mins",
        (5, TimeUnit::Minute) => "5 mins",
        (15, TimeUnit::Minute) => "15 mins",
        (30, TimeUnit::Minute) => "30 mins",
        (1, TimeUnit::Hour) => "1 hour",
        (2, TimeUnit::Hour) => "2 hours",
        (4, TimeUnit::Hour) => "4 hours",
        (1, TimeUnit::Day) => "1 day",
        (1, TimeUnit::Week) => "1 week",
        (1, TimeUnit::Month) => "1 month",
        _ => return Err(ProviderError::unsupported(DataSource::Ibkr, base)),
    };
    Ok(text)
}

/// Formats UTC epoch milliseconds as IBKR `YYYYMMDD-HH:MM:SS`.
fn format_end_time_utc(ms: i64) -> String {
    let days = ms.div_euclid(DAY_MS);
    let (year, month, day) = civil_from_days(days);
    let secs = ms.rem_euclid(DAY_MS) / 1_000;
    format!(
        "{year:04}{month:02}{day:02}-{:02}:{:02}:{:02}",
        secs / 3_600,
        (secs / 60) % 60,
        secs % 60
    )
}

/// Estimates calendar days per trading bar for a US equity schedule.
fn calendar_days_for_bars(base: Timeframe, count: usize) -> i64 {
    let per_bar_days = match base.unit() {
        TimeUnit::Second => f64::from(base.count()) / 23_400.0,
        TimeUnit::Minute => f64::from(base.count()) / 390.0 * 1.6,
        TimeUnit::Hour => f64::from(base.count()) / 6.5 * 1.6,
        TimeUnit::Day => f64::from(base.count()) * 1.5,
        TimeUnit::Week => f64::from(base.count()) * 7.2,
        TimeUnit::Month => f64::from(base.count()) * 31.0,
    };
    ((count as f64) * per_bar_days).ceil().max(1.0) as i64
}

fn format_duration(days: i64) -> String {
    let days = days.max(1);
    if days <= 30 {
        format!("{days} D")
    } else if days <= 364 {
        let weeks = (days + 6) / 7;
        format!("{weeks} W")
    } else {
        let years = ((days + 364) / 365).min(10);
        format!("{years} Y")
    }
}

impl CandleSource for Ibkr {
    fn fetch_candles(&self, request: &CandleRequest<'_>) -> Result<Vec<Kline>, ProviderError> {
        let _now = self.clock.now_ms();
        let fold_plan = plan(DataSource::Ibkr, request.timeframe)?;
        let base = fold_plan.base();
        let bar_size = ibkr_bar_size(base)?;

        let (end_date_time, duration, requested, filter_range, limit) = match request.span {
            Span::Latest(count) => {
                let needed = fold_plan.base_count(count).max(1);
                let days = calendar_days_for_bars(base, needed);
                (String::new(), format_duration(days), needed, None, count)
            }
            Span::Between {
                start_ms,
                end_ms,
                max,
            } => {
                let span_days = ((end_ms.saturating_sub(start_ms) + DAY_MS - 1) / DAY_MS).max(1);
                let needed = fold_plan.base_count(max).max(1);
                let days = span_days.max(calendar_days_for_bars(base, needed));
                (
                    format_end_time_utc(end_ms),
                    format_duration(days),
                    needed,
                    Some((start_ms, end_ms)),
                    max,
                )
            }
        };

        let symbol = request.symbol.as_str();
        let contract = Contract::us_stock(symbol);
        let raw_bars = self
            .gateway
            .historical_bars(&contract, &end_date_time, &duration, bar_size, "TRADES", true)
            .map_err(map_port_error)?;

        let grid = fold_plan.grid();
        let klines: Vec<Kline> = raw_bars
            .into_iter()
            .map(|bar| Kline {
                open_time: bar.time_ms,
                close_time: grid.next_bucket_start_ms(base, bar.time_ms) - 1,
                open: bar.open,
                high: bar.high,
                low: bar.low,
                close: bar.close,
                volume: bar.volume.max(0.0),
            })
            .collect();

        let klines = normalize(klines);
        let truncated = klines.len() >= requested;
        let mut folded = fold_plan.fold(klines, truncated);

        if let Some((start_ms, end_ms)) = filter_range {
            folded.retain(|candle| (start_ms..end_ms).contains(&candle.open_time));
        }

        if limit == 0 {
            folded.clear();
        } else if folded.len() > limit {
            folded.drain(..folded.len() - limit);
        }
        Ok(folded)
    }
}
