//! Descriptors and form fields for Interactive Brokers (Live & Paper) via local TWS / IB Gateway.

use degenview_brokers::{
    AccountModel, BrokerId, ClientIdRules, CredentialField, Descriptor, FieldChoice, FieldKind,
};

pub const ID: BrokerId = BrokerId::new("ibkr");
pub const PAPER_ID: BrokerId = BrokerId::new("ibkr-paper");

pub const FIELD_HOST: &str = "host";
pub const FIELD_PORT: &str = "port";
pub const FIELD_CLIENT_ID: &str = "client_id";

pub const LIVE_PORTS: &[FieldChoice] = &[
    FieldChoice {
        value: "4001",
        label: "IB Gateway Live (4001)",
    },
    FieldChoice {
        value: "7496",
        label: "TWS Live (7496)",
    },
];

pub const PAPER_PORTS: &[FieldChoice] = &[
    FieldChoice {
        value: "4002",
        label: "IB Gateway Paper (4002)",
    },
    FieldChoice {
        value: "7497",
        label: "TWS Paper (7497)",
    },
];

const LIVE_FIELDS: &[CredentialField] = &[
    CredentialField {
        key: FIELD_PORT,
        label: "Socket port",
        hint: "4001 for IB Gateway Live, 7496 for TWS Live",
        secret: false,
        kind: FieldKind::Choice(LIVE_PORTS),
    },
    CredentialField {
        key: FIELD_HOST,
        label: "Host",
        hint: "127.0.0.1 (local machine only)",
        secret: false,
        kind: FieldKind::Text,
    },
    CredentialField {
        key: FIELD_CLIENT_ID,
        label: "Client ID",
        hint: "10 (must not clash with another API client)",
        secret: false,
        kind: FieldKind::Text,
    },
];

const PAPER_FIELDS: &[CredentialField] = &[
    CredentialField {
        key: FIELD_PORT,
        label: "Socket port",
        hint: "4002 for IB Gateway Paper, 7497 for TWS Paper",
        secret: false,
        kind: FieldKind::Choice(PAPER_PORTS),
    },
    CredentialField {
        key: FIELD_HOST,
        label: "Host",
        hint: "127.0.0.1 (local machine only)",
        secret: false,
        kind: FieldKind::Text,
    },
    CredentialField {
        key: FIELD_CLIENT_ID,
        label: "Client ID",
        hint: "10 (must not clash with another API client)",
        secret: false,
        kind: FieldKind::Text,
    },
];

const SETUP_STEPS: &[&str] = &[
    "Open IB Gateway or Trader Workstation (TWS) on this computer and sign in.",
    "Open Configure ▸ Settings ▸ API ▸ Settings and tick Enable ActiveX and Socket Clients.",
    "Untick Read-Only API if you want to place, edit or cancel orders from DegenView, and keep Allow connections from localhost only ticked.",
    "Check the Socket port (4001/4002 for IB Gateway, 7496/7497 for TWS) and enter 127.0.0.1 and a Client ID below.",
];

pub static DESCRIPTOR: Descriptor = Descriptor {
    id: ID,
    display_name: "Interactive Brokers",
    credential_fields: LIVE_FIELDS,
    setup_steps: SETUP_STEPS,
    permission_note: "Connects locally over 127.0.0.1 to IB Gateway or TWS. DegenView never moves funds or initiates transfers.",
    docs_url: "https://www.interactivebrokers.com/campus/ibkr-api-page/twsapi-doc/",
    client_id: ClientIdRules {
        max_len: 36,
        idempotent: false,
    },
    market_source: "ibkr",
    account_model: AccountModel::SubAccounts,
    real_money: true,
    experimental: true,
    min_request_gap_ms: 50,
};

pub static PAPER_DESCRIPTOR: Descriptor = Descriptor {
    id: PAPER_ID,
    display_name: "Interactive Brokers Paper",
    credential_fields: PAPER_FIELDS,
    setup_steps: SETUP_STEPS,
    permission_note: "Connects locally over 127.0.0.1 to a paper IB Gateway or TWS session. Simulated money only.",
    docs_url: "https://www.interactivebrokers.com/campus/ibkr-api-page/twsapi-doc/",
    client_id: ClientIdRules {
        max_len: 36,
        idempotent: false,
    },
    market_source: "ibkr",
    account_model: AccountModel::SubAccounts,
    real_money: false,
    experimental: true,
    min_request_gap_ms: 50,
};
