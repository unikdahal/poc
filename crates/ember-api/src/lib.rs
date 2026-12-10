//! Ember HTTP layer.

// The v1 code addresses the engine as `crate::status::...`; keep those paths.
pub use ember_core::{compat, config, eventlog, events, status, util};
pub use ember_ingest::provider;

pub mod access;
pub mod api;
pub mod server;
pub mod ui;
pub mod v2;
pub mod webui;
