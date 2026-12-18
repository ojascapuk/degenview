//! Pure binary framing, message encoding, and decoding for the Interactive Brokers TWS / IB
//! Gateway socket protocol (server versions 176..=187).
//!
//! No sockets, threads, filesystem access, or wall-clock reads live in this crate; the app's
//! network layer (`service::net::ibkr`) drives the TCP stream and passes frames here.

pub mod decode;
pub mod encode;
pub mod frame;
pub mod types;

#[cfg(test)]
mod tests;

use thiserror::Error;

/// Errors produced when framing, encoding, or decoding TWS socket messages.
#[derive(Debug, Error)]
pub enum WireError {
    #[error("I/O error on TWS wire: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid TWS frame length: {0}")]
    InvalidFrameLength(usize),
    #[error("invalid UTF-8 in TWS message: {0}")]
    Utf8(#[from] std::str::Utf8Error),
    #[error("malformed TWS message ({context}): {detail}")]
    Malformed {
        context: &'static str,
        detail: String,
    },
    #[error("unsupported TWS server version {0} (requires >= {1})")]
    UnsupportedServerVersion(i32, i32),
}
