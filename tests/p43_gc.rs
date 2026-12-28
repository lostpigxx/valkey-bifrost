//! The subprocess owns a fresh disposable database. Never accept a caller's PD.
#![cfg(feature = "fault-injection")]

#[path = "common/gc.rs"]
mod gc;

#[tokio::test]
#[ignore = "owns temporary PD and TiKV, requires the fault profile"]
async fn reject_expired_shard_snapshots() {
    gc::advance("tests/p43_storage.py").await;
}
