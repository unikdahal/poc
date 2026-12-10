//! Ember ingest: where event logs live and how they are read.

pub mod objstore;
pub mod provider;

pub use objstore::open_log_store;
