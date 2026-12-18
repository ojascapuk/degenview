//! Combined broker registry: upstream `degenview_brokers` adapters plus native in-app brokers
//! (Interactive Brokers live & paper).

use degenview_brokers::{Broker, BrokerId};

pub fn all() -> Vec<&'static dyn Broker> {
    let mut brokers = degenview_brokers::registry::all();
    brokers.extend_from_slice(crate::trading::ibkr::all());
    brokers
}

pub fn by_id(id: BrokerId) -> Option<&'static dyn Broker> {
    degenview_brokers::registry::by_id(id)
        .or_else(|| crate::trading::ibkr::all().iter().copied().find(|b| b.descriptor().id == id))
}

pub fn id_for(text: &str) -> Option<BrokerId> {
    degenview_brokers::registry::id_for(text).or_else(|| crate::trading::ibkr::id_for(text))
}
