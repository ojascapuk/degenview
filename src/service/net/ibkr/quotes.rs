//! Bounded market-data subscriptions for displayed prices. Snapshot requests for
//! order entry remain independent. A delayed trade belongs to its exchange time.
use super::*;

pub(crate) type Prices = (TickQuote, Option<(i64, f64)>);

pub(super) struct Subscription {
    symbol: String,
    read: Instant,
    updated: Instant,
    tick: TickQuote,
    trade: Option<(i64, f64)>,
}

impl TickQuote {
    pub(super) fn update(&mut self, kind: i32, value: f64) -> bool {
        let field = match kind {
            1 | 66 => &mut self.bid,
            2 | 67 => &mut self.ask,
            4 | 68 => &mut self.last,
            9 | 75 => &mut self.close,
            _ => return false,
        };
        *field = (value.is_finite() && value > 0.0).then_some(value);
        true
    }
}

impl Subscription {
    pub(super) fn price(&mut self, kind: i32, price: f64) {
        if self.tick.update(kind, price) {
            self.updated = Instant::now();
        }
    }

    pub(super) fn timestamp(&mut self, ms: i64) {
        // The last price and timestamp arrive separately. An unchanged last
        // can have another trade timestamp without a new price message.
        if let Some(price) = self.tick.last
            && self.trade.is_none_or(|(previous, _)| ms >= previous)
        {
            self.trade = Some((ms, price));
            self.updated = Instant::now();
        }
    }
}

impl IbkrClient {
    pub(crate) fn watch_prices(&self, symbol: &str) -> Result<(), IbkrNetError> {
        let id = self.shared.next_req_id();
        let frame = encode::req_mkt_data(id, &Contract::us_stock(symbol), false)?;
        {
            let mut router = self.market_router(false)?;
            if let Some(sub) = router
                .prices
                .values_mut()
                .find(|s| s.symbol.eq_ignore_ascii_case(symbol))
            {
                sub.read = Instant::now();
                return Ok(());
            }
            if router.prices.len() >= self.config.stream_limit {
                return Ok(());
            }
            router.prices.insert(
                id,
                Subscription {
                    symbol: symbol.to_owned(),
                    read: Instant::now(),
                    updated: Instant::now(),
                    tick: TickQuote::default(),
                    trade: None,
                },
            );
        }
        self.send_frame(&frame).inspect_err(|_| {
            lock(&self.shared.router).prices.remove(&id);
        })
    }

    pub(crate) fn prices(&self, symbol: &str) -> Option<Prices> {
        if !self.is_connected() {
            return None;
        }
        let mut router = lock(&self.shared.router);
        if router.backend_down.is_some() || matches!(router.us_quotes, Some(Err(_))) {
            return None;
        }
        let sub = router
            .prices
            .values_mut()
            .find(|s| s.symbol.eq_ignore_ascii_case(symbol))?;
        sub.read = Instant::now();
        (sub.updated.elapsed() < Duration::from_secs(self.config.stream_stale_secs)
            && sub.tick != TickQuote::default())
        .then_some((sub.tick, sub.trade))
    }

    pub(super) fn expire_prices(&self) {
        let mut expired = vec![];
        lock(&self.shared.router).prices.retain(|id, sub| {
            let keep = sub.read.elapsed() < Duration::from_secs(self.config.stream_idle_secs)
                && sub.updated.elapsed() < Duration::from_secs(self.config.stream_stale_secs);
            if !keep {
                expired.push(*id);
            }
            keep
        });
        for id in expired {
            if let Ok(frame) = encode::cancel_mkt_data(id) {
                let _ = self.send_frame(&frame);
            }
        }
    }
}
