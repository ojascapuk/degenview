//! Process-wide IBKR settings. Never read configuration from the rendering loop.
use degenview_market::ports::ibkr::HistoryPolicy;
use serde::Deserialize;
use std::sync::OnceLock;
use std::time::Duration;

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IbkrConfig {
    pub connect_secs: u64,
    pub handshake_secs: u64,
    pub write_secs: u64,
    pub search_secs: u64,
    pub contract_secs: u64,
    pub quote_secs: u64,
    pub account_secs: u64,
    pub preview_secs: u64,
    pub history_secs: u64,
    pub refresh_secs: u64,
    pub retry_after_secs: u64,
    pub farm_wait_ms: u64,
    pub stream_poll_ms: u64,
    pub pacing_window_secs: u64,
    pub pacing_requests: usize,
    pub market_data_type: i32,
    pub market_client_id: i32,
    pub history: HistoryPolicy,
    pub cache: CacheConfig,
    pub min_request_interval_ms: u64,
    pub max_concurrent_requests: usize,
    pub duplicate_secs: u64,
    pub queue_secs: u64,
    pub streaming: bool,
    pub stream_idle_secs: u64,
    pub stream_stale_secs: u64,
    pub stream_limit: usize,
    pub stream_refresh_secs: u64,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheConfig {
    pub enabled: bool,
    pub initial_bars: usize,
    pub page_bars: usize,
    pub max_bars_per_series: usize,
    pub max_size_mb: usize,
    pub refresh_overlap_bars: usize,
    pub allow_offline_charts: bool,
    pub auto_backfill: bool,
    pub revalidate_hours: u64,
    pub retention_days: Retention,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retention {
    #[serde(rename = "1m")]
    pub minute: u32,
    #[serde(rename = "5m")]
    pub five: u32,
    #[serde(rename = "15m")]
    pub quarter: u32,
    #[serde(rename = "30m")]
    pub half: u32,
    #[serde(rename = "1h")]
    pub hour: u32,
    #[serde(rename = "1d")]
    pub day: u32,
    #[serde(rename = "1w")]
    pub week: u32,
}

impl CacheConfig {
    fn valid(self) -> bool {
        let r = self.retention_days;
        (1..=100_000).contains(&self.max_bars_per_series)
            && (1..=self.max_bars_per_series).contains(&self.initial_bars)
            && (1..=self.max_bars_per_series).contains(&self.page_bars)
            && (1..=self.initial_bars).contains(&self.refresh_overlap_bars)
            && (1..=65536).contains(&self.max_size_mb)
            && (1..=8760).contains(&self.revalidate_hours)
            && [r.minute, r.five, r.quarter, r.half, r.hour, r.day, r.week]
                .iter()
                .all(|n| (1..=36500).contains(n))
    }
}

static CONFIG: OnceLock<Result<IbkrConfig, String>> = OnceLock::new();

impl IbkrConfig {
    pub fn get() -> Result<Self, String> {
        CONFIG
            .get_or_init(|| {
                let overrides = std::env::var_os("DEGENVIEW_IBKR_CONFIG")
                    .map(std::fs::read_to_string)
                    .transpose()
                    .map_err(|e| e.to_string())?;
                Self::parse(overrides.as_deref().unwrap_or("{}"))
            })
            .clone()
    }

    pub(crate) fn parse(input: &str) -> Result<Self, String> {
        let mut defaults: serde_json::Value =
            serde_json::from_str(include_str!("../../../../assets/ibkr.json"))
                .map_err(|e| e.to_string())?;
        let overrides: serde_json::Map<String, serde_json::Value> =
            serde_json::from_str(input).map_err(|e| e.to_string())?;
        fn apply(target: &mut serde_json::Value, value: serde_json::Value) {
            if let (Some(fields), Some(existing)) = (value.as_object(), target.as_object_mut()) {
                for (key, field) in fields {
                    apply(
                        existing
                            .entry(key.clone())
                            .or_insert(serde_json::Value::Null),
                        field.clone(),
                    );
                }
            } else {
                *target = value;
            }
        }
        apply(&mut defaults, serde_json::Value::Object(overrides));
        let cfg: Self = serde_json::from_value(defaults).map_err(|e| e.to_string())?;
        if [
            cfg.duplicate_secs,
            cfg.queue_secs,
            cfg.stream_idle_secs,
            cfg.stream_stale_secs,
            cfg.stream_refresh_secs,
            cfg.connect_secs,
            cfg.handshake_secs,
            cfg.write_secs,
            cfg.search_secs,
            cfg.contract_secs,
            cfg.refresh_secs,
            cfg.retry_after_secs,
            cfg.quote_secs,
            cfg.account_secs,
            cfg.preview_secs,
            cfg.history_secs,
            cfg.pacing_window_secs,
        ]
        .iter()
        .any(|s| !(1..=3600).contains(s))
            || !(1..=60000).contains(&cfg.farm_wait_ms)
            || !(1..=5000).contains(&cfg.stream_poll_ms)
            || !(1..=10000).contains(&cfg.pacing_requests)
            || !(1..=4).contains(&cfg.market_data_type)
            || !(1..=i32::MAX - 4).contains(&cfg.market_client_id)
            || !cfg.history.valid()
            || !cfg.cache.valid()
            || !(1..=50).contains(&cfg.max_concurrent_requests)
            || !(1..=10000).contains(&cfg.min_request_interval_ms)
            || !(1..=100).contains(&cfg.stream_limit)
        {
            return Err("DEGENVIEW_IBKR_CONFIG: value outside supported range".into());
        }
        Ok(cfg)
    }

    /// Read on frames only after a worker has initialized the config.
    pub fn cached() -> Option<Self> {
        CONFIG.get()?.as_ref().ok().copied()
    }

    pub fn streams(self) -> bool {
        self.streaming && self.market_data_type == 1
    }

    pub fn cached_refresh() -> Option<Duration> {
        CONFIG.get()?.as_ref().ok().map(|cfg| {
            Duration::from_secs(if cfg.streams() {
                cfg.stream_refresh_secs
            } else {
                cfg.refresh_secs
            })
        })
    }

    pub fn history_timeout(self) -> Duration {
        Duration::from_secs(self.history_secs)
    }
}
