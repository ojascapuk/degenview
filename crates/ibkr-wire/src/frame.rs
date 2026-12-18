//! Low-level TWS binary length-prefixed framing and NUL-delimited field helpers.

use std::io::{Read, Write};

use crate::WireError;

/// Protocol magic prefix sent by every v100+ TWS/IB Gateway client.
pub const API_PREFIX: &[u8] = b"API\0";
/// Minimum negotiated server version supported by this codec (`MIN_SERVER_VER_BOND_ISSUERID`).
pub const MIN_SERVER_VERSION: i32 = 176;
/// Maximum negotiated server version advertised during the handshake.
pub const MAX_SERVER_VERSION: i32 = 187;
/// Defensive upper bound for a single TWS wire frame (16 MiB).
pub const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;

/// Builds the initial handshake packet (`"API\0"` + 4-byte BE length + `"v176..187"`).
pub fn encode_handshake_request() -> Vec<u8> {
    let version = format!("v{MIN_SERVER_VERSION}..{MAX_SERVER_VERSION}");
    let mut out = Vec::with_capacity(API_PREFIX.len() + 4 + version.len());
    out.extend_from_slice(API_PREFIX);
    out.extend_from_slice(&(version.len() as u32).to_be_bytes());
    out.extend_from_slice(version.as_bytes());
    out
}

/// Encodes NUL-terminated fields into a 4-byte big-endian length-prefixed wire frame.
pub fn encode_message(fields: &[&str]) -> Result<Vec<u8>, WireError> {
    let payload_len: usize = fields.iter().map(|field| field.len() + 1).sum();
    if payload_len > MAX_FRAME_BYTES {
        return Err(WireError::InvalidFrameLength(payload_len));
    }
    let mut out = Vec::with_capacity(4 + payload_len);
    out.extend_from_slice(&(payload_len as u32).to_be_bytes());
    for field in fields {
        out.extend_from_slice(field.as_bytes());
        out.push(0);
    }
    Ok(out)
}

/// Reads a single 4-byte length-prefixed frame payload from `reader`.
pub fn read_frame(reader: &mut impl Read) -> Result<Vec<u8>, WireError> {
    let mut len_buf = [0_u8; 4];
    reader.read_exact(&mut len_buf)?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_BYTES {
        return Err(WireError::InvalidFrameLength(len));
    }
    let mut payload = vec![0_u8; len];
    reader.read_exact(&mut payload)?;
    Ok(payload)
}

/// Writes `bytes` completely and flushes `writer`.
pub fn write_raw(writer: &mut impl Write, bytes: &[u8]) -> Result<(), WireError> {
    writer.write_all(bytes)?;
    writer.flush()?;
    Ok(())
}

/// Splits a NUL-terminated UTF-8 payload into individual string fields.
pub fn split_fields(payload: &[u8]) -> Result<Vec<&str>, WireError> {
    let trimmed = payload.strip_suffix(&[0]).unwrap_or(payload);
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    trimmed
        .split(|&byte| byte == 0)
        .map(|slice| Ok(std::str::from_utf8(slice)?))
        .collect()
}
