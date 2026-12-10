//! Ember ingest: where event logs live, how they are read, and indexing.

pub mod indexer;
pub mod objstore;
pub mod provider;

pub use objstore::open_log_store;
