//! Ember core: event-log parsing and the status engine. Everything that has to
//! match Apache Spark byte-for-byte lives here; the rest of Ember builds on it.

pub mod compat;
pub mod config;
pub mod eventlog;
pub mod acl;
pub mod redact;
pub mod events;
pub mod status;
pub mod storage;
pub mod util;
