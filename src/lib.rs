//! Bifrost's protocol and storage do not depend on a running Valkey server.
pub mod protocol;
mod record;
pub mod storage;
pub use record::{Owner, State};
mod cache;
mod group;
mod module;
mod reads;
