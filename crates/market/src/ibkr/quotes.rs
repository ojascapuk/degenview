//! Snapshot quotes for watchlists via IB Gateway `reqMktData`.

use super::{Ibkr, map_port_error};
use crate::error::{ErrorKind, ProviderError};
use crate::venue::quotes::{Fetched, Outcome, QuoteRequest, QuoteSource};
use degenview_ibkr_wire::types::Contract;
use degenview_market_core::DataSource;
use degenview_market_core::exchange::Market;
use degenview_market_core::market::quote::SourceQuote;

impl QuoteSource for Ibkr {
    fn batch_size(&self, _: Market) -> usize {
        20
    }

    fn fetch_quotes(&self, _: Market, requests: &[QuoteRequest]) -> Result<Fetched, ProviderError> {
        let mut outcome = Outcome::default();
        if requests.is_empty() {
            return Ok(Fetched::from(outcome));
        }
        if !self.gateway.is_configured() {
            let symbols = requests
                .iter()
                .map(|r| r.symbol.as_str().to_owned())
                .collect();
            return Ok(Fetched::from(Outcome::failing(
                symbols,
                ProviderError::new(DataSource::Ibkr, ErrorKind::MissingKey),
            )));
        }
        for req in requests {
            let symbol = req.symbol.as_str().to_owned();
            let contract = Contract::us_stock(&symbol);
            match self.gateway.snapshot_quote(&contract) {
                Ok(tick) => {
                    let midpoint = match (tick.bid, tick.ask) {
                        (Some(b), Some(a)) if b > 0.0 && a > 0.0 => Some((b + a) * 0.5),
                        _ => None,
                    };
                    let Some(price) = tick
                        .last
                        .filter(|p| *p > 0.0)
                        .or(midpoint)
                        .or_else(|| tick.close.filter(|p| *p > 0.0))
                    else {
                        continue;
                    };
                    outcome.quotes.insert(
                        symbol,
                        SourceQuote {
                            price,
                            previous_day_price: tick.close.filter(|c| *c > 0.0),
                            ..SourceQuote::default()
                        },
                    );
                }
                Err(err) => {
                    let mapped = map_port_error(err);
                    if mapped.is_unknown_symbol() {
                        outcome.rejected.insert(symbol);
                    } else {
                        outcome.failed.push((vec![symbol], mapped));
                    }
                }
            }
        }
        Ok(Fetched::from(outcome))
    }
}
