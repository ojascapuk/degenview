//! Interactive Brokers live and paper brokers backed by local TWS / IB Gateway sockets.

mod connection;
pub mod descriptor;
mod mapping;
#[cfg(test)]
mod tests;

pub use descriptor::{
    DESCRIPTOR, FIELD_CLIENT_ID, FIELD_HOST, FIELD_PORT, ID, PAPER_DESCRIPTOR, PAPER_ID,
};

use self::connection::IbkrConnection;
use self::mapping::{map_net_error, symbol_of};
use crate::service::net::ibkr::{IbkrClient, IbkrEndpoint, is_loopback_host};
use degenview_brokers::error::{BrokerError, ErrorKind, Result};
use degenview_brokers::{Broker, BrokerId, Connection, Credentials, Descriptor, Env, MarketRef, ProductId, ProductResolution};

const DEFAULT_PORT_LIVE: u16 = 4001;
const DEFAULT_PORT_PAPER: u16 = 4002;
const DEFAULT_CLIENT_ID: i32 = 10;

fn resolve_market(descriptor: &'static Descriptor, market: &MarketRef) -> ProductResolution {
    let expected = descriptor.market_source;
    if !market.source.eq_ignore_ascii_case(expected) {
        return ProductResolution::OtherSource { expected };
    }
    match symbol_of(&market.symbol) {
        Some(symbol) => ProductResolution::Market(ProductId::new(symbol)),
        None => ProductResolution::Unrecognised,
    }
}

fn parse_endpoint(credentials: &Credentials, live: bool) -> Result<IbkrEndpoint> {
    let host = credentials
        .get(FIELD_HOST)
        .map(str::trim)
        .filter(|h| !h.is_empty())
        .ok_or_else(|| BrokerError::invalid("Enter the local IB Gateway host (127.0.0.1)."))?;
    if !is_loopback_host(host) {
        return Err(BrokerError::invalid(format!(
            "Only loopback hosts (127.0.0.1 / localhost) are allowed, not {host}."
        )));
    }

    let default_port = if live {
        DEFAULT_PORT_LIVE
    } else {
        DEFAULT_PORT_PAPER
    };
    let port: u16 = match credentials
        .get(FIELD_PORT)
        .map(str::trim)
        .filter(|p| !p.is_empty())
    {
        Some(text) => text
            .parse()
            .map_err(|_| BrokerError::invalid("Socket port must be a valid TCP port number."))?,
        None => default_port,
    };
    if port == 0 {
        return Err(BrokerError::invalid("Socket port must be between 1 and 65535."));
    }
    if live && matches!(port, 4002 | 7497) {
        return Err(BrokerError::invalid(
            "Ports 4002 and 7497 are IBKR paper-trading ports. Use Interactive Brokers Paper for them.",
        ));
    }
    if !live && matches!(port, 4001 | 7496) {
        return Err(BrokerError::invalid(
            "Ports 4001 and 7496 are IBKR live-trading ports. Use Interactive Brokers for them.",
        ));
    }

    let client_id: i32 = match credentials
        .get(FIELD_CLIENT_ID)
        .map(str::trim)
        .filter(|c| !c.is_empty())
    {
        Some(text) => text
            .parse()
            .map_err(|_| BrokerError::invalid("Client ID must be a whole number."))?,
        None => DEFAULT_CLIENT_ID,
    };

    Ok(IbkrEndpoint {
        host: host.to_owned(),
        port,
        client_id,
    })
}

fn open_connection(
    descriptor: &'static Descriptor,
    live: bool,
    credentials: &Credentials,
    env: &Env,
) -> Result<Box<dyn Connection>> {
    let endpoint = parse_endpoint(credentials, live)?;
    let market_endpoint = IbkrEndpoint {
        host: endpoint.host.clone(),
        port: endpoint.port,
        client_id: endpoint.client_id.saturating_add(1),
    };
    let config = crate::service::net::ibkr::IbkrConfig::get().map_err(BrokerError::invalid)?;
    let client = IbkrClient::connect(endpoint, config).map_err(|err| {
        if matches!(err, crate::service::net::ibkr::IbkrNetError::Gateway { .. }) {
            map_net_error(err)
        } else {
            BrokerError::new(
                ErrorKind::Transient,
                format!("Could not connect to IB Gateway / TWS: {err}"),
            )
        }
    })?;
    let conn = IbkrConnection::open(descriptor.id, live, client, env.clock.clone())?;
    crate::service::set_ibkr_market_endpoint(Some(market_endpoint));
    Ok(Box::new(conn))
}

/// Interactive Brokers live brokerage connection (`127.0.0.1:4001` or `7496`).
pub struct Ibkr;

impl Broker for Ibkr {
    fn descriptor(&self) -> &'static Descriptor {
        &DESCRIPTOR
    }

    fn resolve_market(&self, market: &MarketRef) -> ProductResolution {
        resolve_market(&DESCRIPTOR, market)
    }

    fn connect(&self, credentials: &Credentials, env: &Env) -> Result<Box<dyn Connection>> {
        open_connection(&DESCRIPTOR, true, credentials, env)
    }
}

/// Interactive Brokers paper-trading connection (`127.0.0.1:4002` or `7497`).
pub struct IbkrPaper;

impl Broker for IbkrPaper {
    fn descriptor(&self) -> &'static Descriptor {
        &PAPER_DESCRIPTOR
    }

    fn resolve_market(&self, market: &MarketRef) -> ProductResolution {
        resolve_market(&PAPER_DESCRIPTOR, market)
    }

    fn connect(&self, credentials: &Credentials, env: &Env) -> Result<Box<dyn Connection>> {
        open_connection(&PAPER_DESCRIPTOR, false, credentials, env)
    }
}

static ALL: [&'static dyn Broker; 2] = [&Ibkr, &IbkrPaper];

pub fn all() -> &'static [&'static dyn Broker] {
    &ALL
}

pub fn id_for(text: &str) -> Option<BrokerId> {
    ALL.iter()
        .map(|b| b.descriptor().id)
        .find(|id| id.as_str() == text)
}
