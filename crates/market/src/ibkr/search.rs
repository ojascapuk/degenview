//! Symbol search via IB Gateway `reqMatchingSymbols`.

use super::{Ibkr, map_port_error};
use crate::error::{ErrorKind, ProviderError};
use crate::venue::search::{Found, NAME_SEPARATOR, SearchResult, SymbolSearch};
use degenview_market_core::DataSource;

use std::collections::HashMap;

impl SymbolSearch for Ibkr {
    fn search_tickers(&self, query: &str) -> Result<Found, ProviderError> {
        if !self.gateway.is_configured() {
            return Err(ProviderError::new(DataSource::Ibkr, ErrorKind::MissingKey));
        }
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Ok(Found::none());
        }
        let matches = self
            .gateway
            .matching_symbols(trimmed)
            .map_err(map_port_error)?;
        let mut hits: Vec<SearchResult> = Vec::new();
        let mut seen: HashMap<String, (usize, bool)> = HashMap::new();
        for m in matches
            .into_iter()
            .filter(|m| m.sec_type.eq_ignore_ascii_case("STK") || m.sec_type.is_empty())
        {
            let ticker = m.symbol.trim().to_uppercase();
            if ticker.is_empty() {
                continue;
            }
            let is_usd = m.currency.trim().eq_ignore_ascii_case("USD");
            let desc = m.description.trim();
            let display = if desc.is_empty() {
                ticker.clone()
            } else {
                format!("{ticker}{NAME_SEPARATOR}{desc}")
            };
            let result = SearchResult::new(DataSource::Ibkr, display, ticker.clone());
            if let Some(&(idx, was_usd)) = seen.get(&ticker) {
                if is_usd && !was_usd {
                    hits[idx] = result;
                    seen.insert(ticker, (idx, true));
                }
            } else {
                seen.insert(ticker, (hits.len(), is_usd));
                hits.push(result);
            }
        }
        Ok(Found::answered(hits))
    }
}
