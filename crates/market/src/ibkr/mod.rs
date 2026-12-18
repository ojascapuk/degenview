//! Interactive Brokers market data venue, backed by the app's local IB Gateway / TWS socket
//! port ([`IbkrGateway`]).

mod klines;
mod quotes;
mod search;
#[cfg(test)]
mod tests;

use super::ports::context::MarketContext;
use super::ports::http::Error as HttpError;
use super::ports::ibkr::{IbkrGateway, IbkrPortError};
use super::venue::Venue;
use super::venue::candles::Candles;
use super::venue::info::{Caching, VenueInfo};
use super::venue::quotes::QuoteSource;
use super::venue::search::SymbolSearch;
use crate::error::{ErrorKind, ProviderError};
use degenview_market_core::DataSource;
use std::sync::Arc;
use std::time::Duration;

pub struct Ibkr {
    pub(super) gateway: Arc<dyn IbkrGateway>,
}

impl Ibkr {
    pub fn new(context: &MarketContext) -> Self {
        Self {
            gateway: context.ibkr.clone(),
        }
    }
}

static INFO: VenueInfo = VenueInfo {
    id: DataSource::Ibkr,
    caching: Caching::Always(Duration::ZERO),
    pace: None,
};

impl Venue for Ibkr {
    fn info(&self) -> &'static VenueInfo {
        &INFO
    }

    fn candles(&self) -> Candles<'_> {
        Candles::Ranged(self)
    }

    fn search(&self) -> &dyn SymbolSearch {
        self
    }

    fn quotes(&self) -> Option<&dyn QuoteSource> {
        Some(self)
    }
}

pub(super) fn map_port_error(error: IbkrPortError) -> ProviderError {
    match error {
        IbkrPortError::NotConfigured => ProviderError::new(DataSource::Ibkr, ErrorKind::MissingKey),
        IbkrPortError::RateLimited(_) => {
            ProviderError::new(DataSource::Ibkr, ErrorKind::RateLimited)
        }
        IbkrPortError::NoData(_) => ProviderError::new(DataSource::Ibkr, ErrorKind::NoData),
        IbkrPortError::UnknownSymbol(_) => {
            ProviderError::new(DataSource::Ibkr, ErrorKind::UnknownSymbol)
        }
        IbkrPortError::Connection(port) => {
            ProviderError::new(DataSource::Ibkr, ErrorKind::GatewayConnection(port))
        }
        IbkrPortError::Permission => ProviderError::new(DataSource::Ibkr, ErrorKind::NotInPlan),
        IbkrPortError::HistoryTimeout(seconds) => {
            ProviderError::new(DataSource::Ibkr, ErrorKind::HistoryTimeout(seconds))
        }
        IbkrPortError::HistoryBusy => ProviderError::new(DataSource::Ibkr, ErrorKind::HistoryBusy),
        IbkrPortError::HistoryOffline => {
            ProviderError::new(DataSource::Ibkr, ErrorKind::HistoryOffline)
        }
        IbkrPortError::Malformed(message) => {
            ProviderError::new(DataSource::Ibkr, ErrorKind::Malformed(message))
        }
        IbkrPortError::Refused(message) => {
            ProviderError::new(DataSource::Ibkr, ErrorKind::Refused(Some(message)))
        }
        IbkrPortError::Transient(message) | IbkrPortError::Unavailable(message) => {
            ProviderError::new(
                DataSource::Ibkr,
                ErrorKind::Transport(HttpError::Network(message)),
            )
        }
    }
}
