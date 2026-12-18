//! Interactive Brokers' ids are stock/ETF tickers (`AAPL`, `BRK.B`), filed and requested in
//! capitals.

use super::SymbolGrammar;

pub struct Grammar;

impl SymbolGrammar for Grammar {
    fn id(&self, symbol: &str) -> String {
        symbol.to_uppercase()
    }

    fn base_asset(&self, symbol: &str) -> String {
        super::stock_ticker_of(symbol)
    }
}
