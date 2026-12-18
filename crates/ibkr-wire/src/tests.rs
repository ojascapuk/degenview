use crate::WireError;
use crate::decode::{Incoming, ServerHandshake, decode_handshake, decode_message};
use crate::encode;
use crate::frame::{
    MAX_FRAME_BYTES, encode_handshake_request, encode_message, read_frame, split_fields,
};
use crate::types::{Contract, GatewayError, OrderRequest, parse_ibkr_timestamp_ms};

#[test]
fn handshake_request_has_api_prefix_and_version_range() {
    let bytes = encode_handshake_request();
    assert!(bytes.starts_with(b"API\0"));
    let mut cursor = &bytes[4..];
    let payload = read_frame(&mut cursor).unwrap();
    assert_eq!(payload, b"v176..187");
}

#[test]
fn handshake_decode_rejects_old_server_versions() {
    let frame = encode_message(&["150", "20261218 09:00:00"]).unwrap();
    let mut cursor = frame.as_slice();
    let payload = read_frame(&mut cursor).unwrap();
    assert!(matches!(
        decode_handshake(&payload),
        Err(WireError::UnsupportedServerVersion(150, 176))
    ));

    let frame = encode_message(&["176", "20261218 09:00:00"]).unwrap();
    let mut cursor = frame.as_slice();
    let payload = read_frame(&mut cursor).unwrap();
    assert_eq!(
        decode_handshake(&payload).unwrap(),
        ServerHandshake {
            server_version: 176,
            connection_time: "20261218 09:00:00".to_owned(),
        }
    );
}

#[test]
fn read_frame_rejects_zero_and_oversize_frames() {
    let zero = [0_u8; 4];
    let mut cursor = zero.as_slice();
    assert!(matches!(
        read_frame(&mut cursor),
        Err(WireError::InvalidFrameLength(0))
    ));

    let too_big = ((MAX_FRAME_BYTES as u32) + 1).to_be_bytes();
    let mut cursor = too_big.as_slice();
    assert!(matches!(
        read_frame(&mut cursor),
        Err(WireError::InvalidFrameLength(_))
    ));
}

#[test]
fn ibkr_timestamps_parse_epoch_daily_and_datetime_formats() {
    assert_eq!(parse_ibkr_timestamp_ms("1734500000"), Some(1_734_500_000_000));
    // 2026-12-18 UTC midnight
    assert_eq!(parse_ibkr_timestamp_ms("20261218"), Some(1_797_552_000_000));
    assert_eq!(
        parse_ibkr_timestamp_ms("20261218-09:30:00"),
        Some(1_797_552_000_000 + (9 * 3_600 + 30 * 60) * 1_000)
    );
    assert_eq!(
        parse_ibkr_timestamp_ms("20261218  09:30:00 US/Eastern"),
        Some(1_797_552_000_000 + (9 * 3_600 + 30 * 60) * 1_000)
    );
    assert_eq!(parse_ibkr_timestamp_ms(""), None);
    assert_eq!(parse_ibkr_timestamp_ms("not-a-date"), None);
}

#[test]
fn gateway_error_classifies_info_pacing_not_found_and_read_only() {
    let info = GatewayError {
        req_id: -1,
        code: 2104,
        message: "Market data farm connection is OK".to_owned(),
    };
    assert!(info.is_info());
    assert!(!info.is_pacing());
    assert!(!info.is_connectivity_loss());
    assert!(!info.is_hmds_broken());

    let hmds_broken = GatewayError {
        req_id: -1,
        code: 2105,
        message: "HMDS data farm connection is broken:ushmds".to_owned(),
    };
    assert!(!hmds_broken.is_info());
    assert!(hmds_broken.is_hmds_broken());

    let lost = GatewayError {
        req_id: -1,
        code: 1100,
        message: "Connectivity between IBKR and Trader Workstation has been lost.".to_owned(),
    };
    assert!(!lost.is_info());
    assert!(lost.is_connectivity_loss());

    let pacing = GatewayError {
        req_id: 7,
        code: 162,
        message: "Historical Market Data Service error message:pacing violation".to_owned(),
    };
    assert!(pacing.is_pacing());

    let not_found = GatewayError {
        req_id: 8,
        code: 200,
        message: "No security definition has been found".to_owned(),
    };
    assert!(not_found.is_not_found());

    let read_only = GatewayError {
        req_id: 9,
        code: 321,
        message: "Error validating request.-'bN' : cause - The API interface is currently in Read-Only mode.".to_owned(),
    };
    assert!(read_only.is_read_only());
}

#[test]
fn encode_place_order_carries_what_if_and_order_ref() {
    let contract = Contract::us_stock("AAPL");
    let req = OrderRequest {
        action: "BUY".to_owned(),
        order_type: "LMT".to_owned(),
        total_quantity: "10".to_owned(),
        lmt_price: Some("185.50".to_owned()),
        aux_price: None,
        tif: "DAY".to_owned(),
        account: "DU1234567".to_owned(),
        order_ref: "dv-client-42".to_owned(),
        what_if: true,
        transmit: true,
        outside_rth: false,
    };
    let frame = encode::place_order(178, 101, &contract, &req).unwrap();
    let mut cursor = frame.as_slice();
    let payload = read_frame(&mut cursor).unwrap();
    let fields = split_fields(&payload).unwrap();
    assert_eq!(fields[0], "3");
    assert_eq!(fields[1], "101");
    assert_eq!(fields[3], "AAPL");
    assert_eq!(fields[6], "0");
    assert!(fields.contains(&"dv-client-42"));
    assert!(fields.contains(&"185.50"));
    // Compare v176 (has faProfile), v178 (no faProfile), and v183 (+customerAccount/pro)
    let v176 = encode::place_order(176, 101, &contract, &req).unwrap();
    let v176_payload = read_frame(&mut v176.as_slice()).unwrap();
    let v176_fields = split_fields(&v176_payload).unwrap();
    assert_eq!(v176_fields.len(), fields.len() + 1);

    let v183 = encode::place_order(183, 101, &contract, &req).unwrap();
    let v183_payload = read_frame(&mut v183.as_slice()).unwrap();
    let v183_fields = split_fields(&v183_payload).unwrap();
    assert_eq!(v183_fields.len(), fields.len() + 2);
}

#[test]
fn decode_round_trips_key_incoming_messages() {
    let acct = encode_message(&["15", "1", "DU1234567, U9999999"]).unwrap();
    let Incoming::ManagedAccounts(accts) = decode_message(&read_frame(&mut acct.as_slice()).unwrap()).unwrap() else {
        panic!("expected ManagedAccounts");
    };
    assert_eq!(accts, ["DU1234567", "U9999999"]);

    let hist = encode_message(&[
        "17",
        "42",
        "20261217  09:30:00",
        "20261218  16:00:00",
        "1",
        "1734500000",
        "100.5",
        "101.0",
        "100.0",
        "100.75",
        "1250",
        "100.6",
        "12",
    ])
    .unwrap();
    let Incoming::HistoricalData { req_id, bars } =
        decode_message(&read_frame(&mut hist.as_slice()).unwrap()).unwrap()
    else {
        panic!("expected HistoricalData");
    };
    assert_eq!(req_id, 42);
    assert_eq!(bars.len(), 1);
    assert_eq!(bars[0].close, 100.75);

    let samples = encode_message(&[
        "79",
        "7",
        "1",
        "265598",
        "AAPL",
        "STK",
        "NASDAQ",
        "USD",
        "2",
        "OPT",
        "CFD",
        "APPLE INC",
        "",
    ])
    .unwrap();
    let Incoming::SymbolSamples { req_id, matches } =
        decode_message(&read_frame(&mut samples.as_slice()).unwrap()).unwrap()
    else {
        panic!("expected SymbolSamples");
    };
    assert_eq!(req_id, 7);
    assert_eq!(matches[0].con_id, 265598);
    assert_eq!(matches[0].description, "APPLE INC");
    assert_eq!(matches[0].derivative_sec_types, ["OPT", "CFD"]);

    // Unset float sentinel (f64::MAX) decodes as None in CommissionReport
    let comm = encode_message(&["59", "1", "exec-1", "1.05", "USD", "1.7976931348623157E308"]).unwrap();
    let Incoming::CommissionReport(msg) =
        decode_message(&read_frame(&mut comm.as_slice()).unwrap()).unwrap()
    else {
        panic!("expected CommissionReport");
    };
    assert_eq!(msg.commission, 1.05);
    assert_eq!(msg.realized_pnl, None);

    // Unknown message IDs never fail decoding
    let unknown = encode_message(&["999", "abc"]).unwrap();
    assert_eq!(
        decode_message(&read_frame(&mut unknown.as_slice()).unwrap()).unwrap(),
        Incoming::Unknown(999)
    );
}
