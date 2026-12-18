//! Symbol search via IB Gateway `reqMatchingSymbols`.

use super::{Ibkr, map_port_error};
use crate::error::{ErrorKind, ProviderError};
use crate::venue::search::{Found, NAME_SEPARATOR, SearchResult, SymbolSearch};
use degenview_market_core::DataSource;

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
        let hits = matches
            .into_iter()
            .filter(|m| m.sec_type.eq_ignore_ascii_case("STK") || m.sec_type.is_empty())
            .map(|m| {
                let ticker = m.symbol.trim().to_uppercase();
                let desc = m.description.trim();
                let display = if desc.is_empty() {
                    ticker.clone()
                } else {
                    format!("{ticker}{NAME_SEPARATOR}{desc}")
                };
                SearchResult::new(DataSource::Ibkr, display, ticker)
            })
            .collect();
        Ok(Found::answered(hits))
    }
}
