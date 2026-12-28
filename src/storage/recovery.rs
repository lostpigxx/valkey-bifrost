//! A durable stripe or root makes both empty-target imports impossible.
//! The only gap is creation in a namespace with no root yet. The creator
//! locks one absent key in the invalid slot range. An importer locks all,
//! then rechecks emptiness at a fresh timestamp before changing 08.
//! These locks are part of pessimistic prewrite, never standalone leases.
use super::*;

pub(super) fn barrier(bucket: u8) -> Vec<u8> {
    vec![1, 0xff, bucket]
}

pub(super) async fn exclude_creators(tx: &mut Transaction) -> Result<()> {
    tx.lock_keys((0..=u8::MAX).map(barrier))
        .await
        .map_err(unavailable)
}

pub(crate) async fn ready_snapshot(
    client: &TransactionClient,
    ts: tikv_client::Timestamp,
) -> Result<(tikv_client::Snapshot, u64)> {
    let mut view = client.snapshot(ts, TransactionOptions::new_optimistic().read_only());
    let raw = view.get(vec![8u8]).await.map_err(unavailable)?;
    Ok((view, stamp::incarnation(raw.as_ref())?))
}

pub(super) async fn current(client: &TransactionClient) -> Result<u64> {
    let ts = client.current_timestamp().await.map_err(unavailable)?;
    Ok(ready_snapshot(client, ts).await?.1)
}

pub(super) async fn check(client: &TransactionClient, admitted: u64) -> Result<()> {
    if current(client).await? != admitted {
        return Err(Error::Corrupt);
    }
    Ok(())
}

pub(super) fn cache_key(incarnation: u64, key: &[u8]) -> Vec<u8> {
    [incarnation.to_be_bytes().as_slice(), key].concat()
}
