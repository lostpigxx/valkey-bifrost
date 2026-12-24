// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.

#![allow(clippy::large_enum_variant)]
#![allow(clippy::enum_variant_names)]

pub use protos::*;

// Bifrost builds the upstream generated protocol as a local dependency.
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod protos {
    include!("generated/mod.rs");
}
