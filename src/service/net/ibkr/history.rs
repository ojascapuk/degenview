//! Only historical reads wait here. Quotes and order traffic never take this lock.
use super::*;
use std::collections::{BTreeSet, VecDeque};

#[derive(Default)]
pub(super) struct Scheduler {
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Default)]
struct State {
    queued: BTreeSet<(bool, i32)>,
    active: HashMap<Vec<u8>, i32>,
    recent: HashMap<Vec<u8>, (Instant, Vec<Bar>)>,
    next: Option<Instant>,
    cooldown: Option<(Instant, i32, String)>,
    small: VecDeque<Instant>,
}

pub(super) struct Permit<'a> {
    gate: &'a Scheduler,
    key: Vec<u8>,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        lock(&self.gate.state).active.remove(&self.key);
        self.gate.changed.notify_all();
    }
}

pub(super) enum Admission<'a> {
    Send(Permit<'a>),
    Shared(Vec<Bar>),
}

impl Scheduler {
    pub(super) fn enter(
        &self,
        cfg: IbkrConfig,
        p: &HistoricalDataParams<'_>,
    ) -> Result<Admission<'_>, IbkrNetError> {
        let key = encode::req_historical_data(&HistoricalDataParams { req_id: 0, ..*p })?;
        let ticket = (!p.end_date_time.is_empty(), p.req_id);
        // IB's rolling ten-minute quota applies to bars of at most 30 seconds.
        let small = p
            .bar_size
            .split_once(' ')
            .is_some_and(|(n, u)| u.starts_with("sec") && n.parse::<u32>().is_ok_and(|n| n <= 30));
        let deadline = Instant::now() + Duration::from_secs(cfg.queue_secs);
        let mut s = lock(&self.state);
        loop {
            let now = Instant::now();
            s.recent.retain(|_, (at, _)| {
                now.duration_since(*at) < Duration::from_secs(cfg.duplicate_secs)
            });
            if let Some((_, bars)) = s.recent.get(&key) {
                let result = bars.clone();
                s.queued.remove(&ticket);
                self.changed.notify_all();
                return Ok(Admission::Shared(result));
            }
            let window = Duration::from_secs(cfg.pacing_window_secs);
            s.small.retain(|at| now.duration_since(*at) < window);
            if let Some((until, code, message)) = &s.cooldown
                && *until > now
            {
                let err = IbkrNetError::Gateway {
                    code: *code,
                    message: message.clone(),
                };
                s.queued.remove(&ticket);
                self.changed.notify_all();
                return Err(err);
            }
            let mut ready = s.next.unwrap_or(now);
            if small && s.small.len() >= cfg.pacing_requests {
                ready = ready.max(s.small[0] + window);
            }
            if now >= deadline || ready > deadline {
                s.queued.remove(&ticket);
                self.changed.notify_all();
                return Err(IbkrNetError::PacingLimit);
            }
            // A duplicate waits for the in-flight answer outside the priority queue.
            // It must not hold an available slot in front of unrelated symbols.
            if s.active.contains_key(&key) {
                s.queued.remove(&ticket);
            } else {
                s.queued.insert(ticket);
            }
            let first = s.queued.first() == Some(&ticket);
            if first && s.active.len() < cfg.max_concurrent_requests && ready <= now {
                s.queued.remove(&ticket);
                s.active.insert(key.clone(), p.req_id);
                if small {
                    s.small.push_back(now);
                }
                s.next = Some(now + Duration::from_millis(cfg.min_request_interval_ms));
                self.changed.notify_all();
                return Ok(Admission::Send(Permit { gate: self, key }));
            }
            let wake = if first && ready > now {
                ready
            } else {
                deadline
            };
            s = self
                .changed
                .wait_timeout(s, wake.saturating_duration_since(now))
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
    }

    pub(super) fn clear(&self) {
        lock(&self.state).recent.clear();
        self.changed.notify_all();
    }
}

impl Permit<'_> {
    pub(super) fn finish(self, cfg: IbkrConfig, result: &Result<Vec<Bar>, IbkrNetError>) {
        let mut s = lock(&self.gate.state);
        match result {
            Ok(bars) => {
                s.recent
                    .insert(self.key.clone(), (Instant::now(), bars.clone()));
            }
            Err(IbkrNetError::Gateway { code, message })
                if *code == 420
                    || (*code == 162 && message.to_ascii_lowercase().contains("pacing")) =>
            {
                s.cooldown = Some((
                    Instant::now() + Duration::from_secs(cfg.retry_after_secs),
                    *code,
                    message.clone(),
                ));
            }
            _ => {}
        }
    }
}

pub(super) struct Subscription {
    key: Vec<u8>,
    bars: Vec<Bar>,
    duration: String,
    updated: Instant,
    read: Instant,
}

impl Subscription {
    pub(super) fn update(&mut self, bar: Bar) {
        self.updated = Instant::now();
        match self.bars.binary_search_by_key(&bar.time_ms, |b| b.time_ms) {
            Ok(i) => self.bars[i] = bar,
            Err(i) => {
                self.bars.insert(i, bar);
                self.bars.remove(0);
            }
        }
    }

    pub(super) fn seed(&mut self, bars: &[Bar]) {
        self.bars = bars.to_vec();
        self.updated = Instant::now();
    }
}

impl IbkrClient {
    pub(super) fn request_history(
        &self,
        mut params: HistoricalDataParams<'_>,
    ) -> Result<Vec<Bar>, IbkrNetError> {
        let req_id = params.req_id;
        let stream = self.config.streams()
            && params.end_date_time.is_empty()
            && !params.bar_size.contains("day")
            && !params.bar_size.contains("week")
            && !params.bar_size.contains("month");
        let key = encode::req_historical_data(&HistoricalDataParams {
            req_id: 0,
            duration: "",
            ..params
        })?;
        {
            let mut r = self.market_router(true)?;
            if stream
                && let Some(sub) = r.streams.values_mut().find(|sub| {
                    sub.key == key
                        && (sub.duration == params.duration || params.duration == "1 D")
                        && !sub.bars.is_empty()
                        && sub.updated.elapsed()
                            < Duration::from_secs(self.config.stream_stale_secs)
                })
            {
                sub.read = Instant::now();
                return Ok(sub.bars.clone());
            }
        }
        let permit = match self.shared.history.enter(self.config, &params)? {
            Admission::Shared(bars) => return Ok(bars),
            Admission::Send(p) => p,
        };
        let (tx, rx) = mpsc::channel();
        let frame = {
            let mut r = self.market_router(true)?;
            params.keep_up_to_date = stream
                && r.streams.len() < self.config.stream_limit
                && !r.streams.values().any(|s| s.key == key)
                && !r.streaming_refused;
            let frame = encode::req_historical_data(&params)?;
            if params.keep_up_to_date {
                r.streams.insert(
                    req_id,
                    Subscription {
                        key,
                        bars: Vec::new(),
                        duration: params.duration.to_owned(),
                        updated: Instant::now(),
                        read: Instant::now(),
                    },
                );
            }
            r.historical.insert(req_id, tx);
            frame
        };
        let result = self.send_frame(&frame).and_then(|_| {
            recv_or_cleanup(rx, self.config.history_timeout(), "historical bars", || {})
        });
        if !result.as_ref().is_ok_and(|bars| !bars.is_empty()) {
            let mut r = lock(&self.shared.router);
            r.historical.remove(&req_id);
            let cancel = r.streams.remove(&req_id).is_some()
                || matches!(result, Err(IbkrNetError::Timeout(_)));
            drop(r);
            if cancel {
                self.cancel_history(req_id);
            }
        }
        // Some accounts permit one-shot history but refuse subscriptions.
        let fallback = params.keep_up_to_date
            && matches!(
                &result,
                Err(IbkrNetError::Gateway {
                    code: 321 | 354 | 10168 | 10186,
                    ..
                })
            )
            && lock(&self.shared.router).streaming_refused;
        permit.finish(self.config, &result);
        if fallback {
            params.req_id = self.shared.next_req_id();
            params.keep_up_to_date = false;
            return self.request_history(params);
        }
        result
    }

    fn cancel_history(&self, id: i32) {
        if let Ok(frame) = encode::cancel_historical_data(id) {
            let _ = self.send_frame(&frame);
        }
    }

    pub(crate) fn maintain_streams(client: &Arc<Self>) {
        if !client.config.streaming {
            return;
        }
        let weak = Arc::downgrade(client);
        let period = Duration::from_secs(client.config.stream_refresh_secs);
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(period);
                let Some(client) = weak.upgrade() else { break };
                if !client.is_connected() {
                    break;
                }
                client.expire_prices();
                let mut r = lock(&client.shared.router);
                let mut expired = Vec::new();
                r.streams.retain(|id, sub| {
                    if !sub.bars.is_empty()
                        && (sub.read.elapsed()
                            >= Duration::from_secs(client.config.stream_idle_secs)
                            || sub.updated.elapsed()
                                >= Duration::from_secs(client.config.stream_stale_secs))
                    {
                        expired.push(*id);
                        false
                    } else {
                        true
                    }
                });
                drop(r);
                for id in expired {
                    client.cancel_history(id);
                }
            }
        });
    }
}
