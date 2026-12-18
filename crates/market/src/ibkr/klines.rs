//! Historical OHLCV candles from IB Gateway `reqHistoricalData`.

use super::{Ibkr, map_port_error};
use crate::candles::{market_plan, normalize};
use crate::error::ProviderError;
use crate::ports::ibkr::{HistoryPolicy, IbkrPortError};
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

fn page_days(policy: HistoryPolicy, base: Timeframe) -> i64 {
    match (base.count(), base.unit()) {
        (1, TimeUnit::Minute) => policy.minute_days,
        (2..=3, TimeUnit::Minute) => policy.short_days,
        (5, TimeUnit::Minute) => policy.five_minute_days,
        (15, TimeUnit::Minute) => policy.quarter_hour_days,
        (_, TimeUnit::Minute) => policy.half_hour_days,
        (_, TimeUnit::Hour) => policy.hour_days,
        (_, TimeUnit::Day) => policy.day_years * 365,
        (_, TimeUnit::Week) => policy.week_years * 365,
        _ => policy.month_years * 365,
    }
}

fn format_duration(days: i64) -> String {
    if days <= 30 {
        format!("{days} D")
    } else if days < 365 {
        format!("{} M", (days + 29) / 30)
    } else {
        format!("{} Y", (days + 364) / 365)
    }
}

impl CandleSource for Ibkr {
    fn fetch_candles(&self, request: &CandleRequest<'_>) -> Result<Vec<Kline>, ProviderError> {
        self.read_history(request, false)
    }

    fn fetch_page(&self, request: &CandleRequest<'_>) -> Result<Vec<Kline>, ProviderError> {
        self.read_history(request, true)
    }
}

impl Ibkr {
    fn read_history(
        &self,
        request: &CandleRequest<'_>,
        one_page: bool,
    ) -> Result<Vec<Kline>, ProviderError> {
        let limit = request.span.count();
        let (start, mut end) = match request.span {
            Span::Latest(_) => (0, None),
            Span::Between {
                start_ms, end_ms, ..
            } => (start_ms, Some(end_ms)),
        };
        if limit == 0 || end.is_some_and(|e| e <= start) {
            return Ok(Vec::new());
        }
        let plan = market_plan(request.symbol, request.timeframe)?;
        let base = plan.base();
        let size = ibkr_bar_size(base)?;
        let policy = self.gateway.history_policy().map_err(map_port_error)?;
        let contract = Contract::us_stock(request.symbol.as_str());
        let use_rth = policy.regular_hours && request.symbol.session().is_regular();
        let needed = plan.base_count(limit);
        let mut candles = Vec::new();
        let mut exhausted = false;
        for _ in 0..if one_page { 1 } else { policy.max_pages } {
            let until = end.map(format_end_time_utc).unwrap_or_default();
            let mut days = calendar_days_for_bars(base, needed.saturating_sub(candles.len()))
                .min(page_days(policy, base));
            if let Some(stop) = end {
                days = days.min((stop.saturating_sub(start).saturating_sub(1) / DAY_MS) + 1);
            }
            let mut attempts = 0;
            let bars = loop {
                let result = self.gateway.historical_bars(
                    &contract,
                    &until,
                    &format_duration(days),
                    size,
                    policy.what_to_show.wire_name(),
                    use_rth,
                );
                match result {
                    Ok(bars) => break bars,
                    Err(IbkrPortError::NoData(_)) if !candles.is_empty() => break Vec::new(),
                    Err(IbkrPortError::HistoryTimeout(_) | IbkrPortError::Transient(_))
                        if attempts < policy.retries && days > 1 =>
                    {
                        days = (days + 1) / 2;
                        attempts += 1;
                    }
                    Err(error) => return Err(map_port_error(error)),
                }
            };
            // IB may repeat the end bar. Only advance on strictly older opens.
            let previous = candles.len();
            let mut oldest = i64::MAX;
            for bar in bars {
                if end.is_some_and(|stop| bar.time_ms >= stop) {
                    continue;
                }
                oldest = oldest.min(bar.time_ms);
                candles.push(Kline {
                    open_time: bar.time_ms,
                    close_time: plan.grid().next_bucket_start_ms(base, bar.time_ms) - 1,
                    open: bar.open,
                    high: bar.high,
                    low: bar.low,
                    close: bar.close,
                    volume: bar.volume.max(0.0),
                });
            }
            if candles.len() == previous || oldest <= start {
                exhausted = true;
                break;
            }
            if candles.len() >= needed {
                break;
            }
            end = Some(oldest);
        }
        let mut folded = plan.fold(normalize(candles), !exhausted);
        if let Span::Between {
            start_ms, end_ms, ..
        } = request.span
        {
            folded.retain(|c| (start_ms..end_ms).contains(&c.open_time));
        }
        folded.drain(..folded.len().saturating_sub(limit));
        Ok(folded)
    }
}
