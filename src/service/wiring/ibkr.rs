//! Application wiring for Interactive Brokers market data (`degenview_market::ports::ibkr::IbkrGateway`).
//!
//! Lazily connects a dedicated loopback [`IbkrClient`] when configured via a live/paper broker
//! session (`set_market_endpoint`) or `DEGENVIEW_IBKR_PORT`.

use crate::service::net::ibkr::{IbkrClient, IbkrConfig, IbkrEndpoint, IbkrNetError};
use degenview_ibkr_wire::types::{Bar, Contract, SymbolMatch};
use degenview_market::ports::ibkr::{IbkrGateway, IbkrPortError, IbkrTick};
use degenview_market_core::lock::lock;
use std::sync::{Arc, Mutex, OnceLock};

fn endpoint_slot() -> &'static Mutex<Option<IbkrEndpoint>> {
    static ENDPOINT: OnceLock<Mutex<Option<IbkrEndpoint>>> = OnceLock::new();
    ENDPOINT.get_or_init(|| Mutex::new(None))
}

/// Sets (or clears) the loopback IB Gateway endpoint used by market-data requests.
pub fn set_market_endpoint(endpoint: Option<IbkrEndpoint>) {
    *lock(endpoint_slot()) = endpoint;
}

/// Reads the explicit endpoint or `DEGENVIEW_IBKR_PORT` environment override.
pub fn configured_endpoint() -> Option<IbkrEndpoint> {
    if let Some(endpoint) = lock(endpoint_slot()).clone() {
        return Some(endpoint);
    }
    let port: u16 = std::env::var("DEGENVIEW_IBKR_PORT")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    if port == 0 {
        return None;
    }
    let host = std::env::var("DEGENVIEW_IBKR_HOST")
        .ok()
        .map(|h| h.trim().to_owned())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "127.0.0.1".to_owned());
    let client_id = std::env::var("DEGENVIEW_IBKR_CLIENT_ID")
        .ok()
        .and_then(|c| c.trim().parse().ok())
        .or_else(|| IbkrConfig::get().ok().map(|cfg| cfg.market_client_id))?;
    Some(IbkrEndpoint {
        host,
        port,
        client_id,
    })
}

struct Connected {
    endpoint: IbkrEndpoint,
    client: Arc<IbkrClient>,
}

/// Lazy loopback `IbkrGateway` backing `DataSource::Ibkr` charts, watchlists, and search.
#[derive(Default)]
pub struct AppIbkrGateway {
    session: Mutex<Option<Connected>>,
    connect_gate: Mutex<()>,
}

pub(crate) fn market() -> &'static Arc<AppIbkrGateway> {
    static MARKET: OnceLock<Arc<AppIbkrGateway>> = OnceLock::new();
    MARKET.get_or_init(|| Arc::new(AppIbkrGateway::new()))
}

impl AppIbkrGateway {
    pub(crate) fn watch_prices(&self, symbol: &str) {
        if let Ok(client) = self.client()
            && let Err(err) = client.watch_prices(symbol)
        {
            self.drop_if_disconnected(&client, &err);
        }
    }

    pub(crate) fn prices(&self, symbol: &str) -> Option<crate::service::net::ibkr::Prices> {
        lock(&self.session).as_ref()?.client.prices(symbol)
    }

    pub fn new() -> Self {
        Self::default()
    }

    fn client(&self) -> Result<Arc<IbkrClient>, IbkrPortError> {
        let config = IbkrConfig::get().map_err(IbkrPortError::Refused)?;
        let Some(endpoint) = configured_endpoint() else {
            *lock(&self.session) = None;
            return Err(IbkrPortError::NotConfigured);
        };

        {
            let guard = lock(&self.session);
            if let Some(connected) = guard.as_ref()
                && connected.endpoint == endpoint
                && connected.client.is_connected()
            {
                return Ok(Arc::clone(&connected.client));
            }
        }

        let _connecting = lock(&self.connect_gate);
        {
            let guard = lock(&self.session);
            if let Some(connected) = guard.as_ref()
                && connected.endpoint == endpoint
                && connected.client.is_connected()
            {
                return Ok(Arc::clone(&connected.client));
            }
        }

        let client = Arc::new(IbkrClient::connect(endpoint.clone(), config).map_err(
            |err| match err {
                IbkrNetError::Io(_) => IbkrPortError::Connection(endpoint.port),
                other => map_err(other),
            },
        )?);
        IbkrClient::maintain_streams(&client);
        let mut guard = lock(&self.session);
        *guard = Some(Connected {
            endpoint,
            client: Arc::clone(&client),
        });
        Ok(client)
    }

    fn drop_if_disconnected(&self, client: &Arc<IbkrClient>, err: &IbkrNetError) {
        if matches!(
            err,
            IbkrNetError::Disconnected
                | IbkrNetError::Io(_)
                | IbkrNetError::Wire(degenview_ibkr_wire::WireError::Io(_))
        ) {
            let mut session = lock(&self.session);
            if session
                .as_ref()
                .is_some_and(|current| Arc::ptr_eq(&current.client, client))
            {
                *session = None;
            }
        }
    }
}

impl IbkrGateway for AppIbkrGateway {
    fn is_configured(&self) -> bool {
        configured_endpoint().is_some()
    }

    fn matching_symbols(&self, pattern: &str) -> Result<Vec<SymbolMatch>, IbkrPortError> {
        let client = self.client()?;
        client.matching_symbols(pattern).map_err(|err| {
            self.drop_if_disconnected(&client, &err);
            map_err(err)
        })
    }

    fn history_policy(
        &self,
    ) -> Result<degenview_market::ports::ibkr::HistoryPolicy, IbkrPortError> {
        IbkrConfig::get()
            .map(|cfg| cfg.history)
            .map_err(IbkrPortError::Refused)
    }

    fn historical_bars(
        &self,
        contract: &Contract,
        end_date_time: &str,
        duration: &str,
        bar_size: &str,
        what_to_show: &str,
        use_rth: bool,
    ) -> Result<Vec<Bar>, IbkrPortError> {
        let client = self.client()?;
        client
            .historical_bars(
                contract,
                end_date_time,
                duration,
                bar_size,
                what_to_show,
                use_rth,
            )
            .map_err(|err| {
                self.drop_if_disconnected(&client, &err);
                if matches!(err, IbkrNetError::Timeout(_)) {
                    IbkrPortError::HistoryTimeout(client.config.history_secs)
                } else {
                    map_err(err)
                }
            })
    }

    fn snapshot_quote(&self, contract: &Contract) -> Result<IbkrTick, IbkrPortError> {
        let client = self.client()?;
        client
            .snapshot_quote(contract)
            .map(|tick| IbkrTick {
                bid: tick.bid,
                ask: tick.ask,
                last: tick.last,
                close: tick.close,
            })
            .map_err(|err| {
                self.drop_if_disconnected(&client, &err);
                map_err(err)
            })
    }
}

fn map_err(err: IbkrNetError) -> IbkrPortError {
    match err {
        IbkrNetError::PacingLimit => IbkrPortError::HistoryBusy,
        IbkrNetError::Gateway { code, message } => {
            let detail = message.to_ascii_lowercase();
            match code {
                2105 => IbkrPortError::HistoryOffline,
                354 | 10168 | 10186 => IbkrPortError::Permission,
                162 | 165 if detail.contains("permission") || detail.contains("not subscribed") => {
                    IbkrPortError::Permission
                }
                162 | 165 if detail.contains("no data") || detail.contains("no historical") => {
                    IbkrPortError::NoData(message)
                }
                162 if detail.contains("pacing") => IbkrPortError::RateLimited(message),
                162 if detail.contains("timed out") || detail.contains("timeout") => {
                    IbkrPortError::Transient(message)
                }
                420 => IbkrPortError::RateLimited(message),
                200 => IbkrPortError::UnknownSymbol(message),
                -1 => IbkrPortError::Malformed(message),
                1100 | 1300 | 2103 => IbkrPortError::Unavailable(message),
                _ => IbkrPortError::Refused(format!("{code} — {message}")),
            }
        }
        IbkrNetError::Disconnected
        | IbkrNetError::Io(_)
        | IbkrNetError::Wire(degenview_ibkr_wire::WireError::Io(_)) => {
            IbkrPortError::Transient(err.to_string())
        }
        other => IbkrPortError::Unavailable(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn historical_service_errors_are_not_all_pacing_violations() {
        let classify = |message: &str| {
            map_err(IbkrNetError::Gateway {
                code: 162,
                message: message.into(),
            })
        };
        assert!(matches!(
            classify("No market data permissions for TSLA"),
            IbkrPortError::Permission
        ));
        assert!(matches!(
            classify("HMDS query returned no data"),
            IbkrPortError::NoData(_)
        ));
        assert!(matches!(
            classify("Historical data request pacing violation"),
            IbkrPortError::RateLimited(_)
        ));
        assert!(matches!(
            classify("HMDS request timed out"),
            IbkrPortError::Transient(_)
        ));
        assert!(matches!(
            classify("query cancelled"),
            IbkrPortError::Refused(_)
        ));
    }
}
