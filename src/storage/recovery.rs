//! A durable stripe or root makes both empty-target imports impossible.
//! The only gap is creation in a namespace with no root yet. The creator
//! locks one absent key in the invalid slot range. An importer locks all,
//! then rechecks emptiness at a fresh timestamp before changing 08.
//! These locks are part of pessimistic prewrite, never standalone leases.
use super::*;

const INCARNATION: &[u8] = &[8];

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
    let raw = view.get(INCARNATION.to_vec()).await.map_err(unavailable)?;
    Ok((view, stamp::incarnation(raw.as_ref())?))
}

/// Only publish a complete, validated batch. A lock on any key must go
/// through the original recovery-first read with its distinct lock policies.
pub(crate) async fn try_ready_batch(
    client: &TransactionClient,
    ts: &tikv_client::Timestamp,
    keys: &[Vec<u8>],
) -> Result<Option<(Map, u64)>> {
    let options = TransactionOptions::new_optimistic()
        .read_only()
        .no_resolve_locks();
    let mut view = client.snapshot(ts.clone(), options);
    let query = keys.iter().cloned().chain([INCARNATION.to_vec()]);
    let pairs = match view.batch_get(query).await {
        Ok(pairs) => pairs,
        Err(tikv_client::Error::ResolveLockError(locks)) if !locks.is_empty() => {
            #[cfg(feature = "fault-injection")]
            tikv_client::test_gate::pause("get_lock_fallback").await;
            return Ok(None);
        }
        Err(err) => {
            // Preserve the original priority of an invalid restore marker.
            // Even if it is valid, never reclassify a failed batch as a miss.
            ready_snapshot(client, ts.clone()).await?;
            return Err(unavailable(err));
        }
    };
    let mut values = by_key(pairs);
    let incarnation = stamp::incarnation(values.remove(INCARNATION).as_ref())?;
    Ok(Some((values, incarnation)))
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

#[cfg(all(test, feature = "batch-get-incarnation"))]
#[test]
#[ignore = "writes recovery markers in a disposable TiKV via tests/stack.py"]
fn locked_incarnation_is_checked_before_publishing_the_batch() {
    let pd = std::env::var("BIFROST_TEST_PD").unwrap();
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let meta = stripe_key(903, 1);
    // Drop the single-threaded runtime before it can commit the secondary.
    runtime().block_on(async {
        let client = TransactionClient::new(vec![pd.clone()]).await.unwrap();
        let mut tx = client.begin_pessimistic().await.unwrap();
        tx.put(meta.clone(), State::default().encode())
            .await
            .unwrap();
        tx.put(INCARNATION.to_vec(), 42u64.to_be_bytes().to_vec())
            .await
            .unwrap();
        assert!(tx.commit().await.unwrap().is_some());
    });
    runtime().block_on(async {
        let client = TransactionClient::new(vec![pd]).await.unwrap();
        let reads = Reads::new();
        let ts = client.current_timestamp().await.unwrap();
        assert!(try_ready_batch(&client, &ts, std::slice::from_ref(&meta))
            .await
            .unwrap()
            .is_none());
        for _ in 0..2 {
            let batch = reads.register(&meta, None, true);
            let view = reads.view(&batch, &client).await.unwrap();
            assert_eq!(view.incarnation, 42);
            assert_eq!(view.values.len(), 1);
            assert_eq!(view.values[&meta], State::default().encode());
            assert_eq!(reads.locks.counts(), (0, 0, 0));
        }
        for invalid in [vec![0; 8], b"importing".to_vec()] {
            let mut tx = client.begin_pessimistic().await.unwrap();
            tx.put(INCARNATION.to_vec(), invalid).await.unwrap();
            assert!(tx.commit().await.unwrap().is_some());
            let batch = reads.register(&meta, None, true);
            assert!(matches!(
                reads.view(&batch, &client).await,
                Err(Error::Corrupt)
            ));
        }
    });
}
