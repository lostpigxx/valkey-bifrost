//! Contract tests for the small local tikv-client extension.
use std::time::Duration;
use tikv_client::transaction::{HeartbeatOption, Mutation};
use tikv_client::{CheckLevel, TransactionClient, TransactionOptions};

async fn connect() -> TransactionClient {
    let pd = std::env::var("BIFROST_TEST_PD").unwrap();
    TransactionClient::new(vec![pd]).await.unwrap()
}

fn put(key: &str, value: u8) -> Mutation {
    Mutation::Put(key.to_owned().into(), vec![value])
}

#[tokio::test]
#[ignore = "requires isolated TiKV via tests/stack.py"]
async fn locked_batch_requires_the_entire_set_in_the_same_active_transaction() {
    let client = connect().await;
    let a = "locked:a";
    let b = "locked:b";
    let mut tx = client.begin_pessimistic().await.unwrap();
    assert_eq!(tx.get_for_update(a.to_owned()).await.unwrap(), None);
    assert_eq!(tx.get(b.to_owned()).await.unwrap(), None);
    assert!(tx.batch_mutate_locked([put(a, 1), put(b, 2)]).is_err());
    // The first key must still be unmodified despite the rejected batch.
    assert_eq!(tx.get(a.to_owned()).await.unwrap(), None);
    let mut other = client.begin_pessimistic().await.unwrap();
    assert!(other.batch_mutate_locked([put(a, 3)]).is_err());
    other.rollback().await.unwrap();
    tx.batch_mutate_locked([put(a, 4)]).unwrap();
    assert!(tx.batch_mutate_locked([put(a, 5)]).is_err());
    tx.rollback().await.unwrap();
    assert!(tx.batch_mutate_locked([put(a, 6)]).is_err());

    let mut optimistic = client.begin_optimistic().await.unwrap();
    assert_eq!(optimistic.get_for_update(a.to_owned()).await.unwrap(), None);
    assert!(optimistic.batch_mutate_locked([put(a, 7)]).is_err());
    optimistic.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated TiKV and expiration of a real 20s pessimistic lock"]
async fn prewrite_rejects_expired_lock_after_another_writer_commits() {
    let client = connect().await;
    let key = "locked:expired";
    // Only the abandoned transaction in this test disables heartbeats.
    let options = TransactionOptions::new_pessimistic()
        .heartbeat_option(HeartbeatOption::NoHeartbeat)
        .try_one_pc()
        .drop_check(CheckLevel::Warn);
    let mut stale = client.begin_with_options(options).await.unwrap();
    stale.get_for_update(key.to_owned()).await.unwrap();
    tokio::time::sleep(Duration::from_secs(21)).await;
    let mut winner = client.begin_pessimistic().await.unwrap();
    winner.put(key.to_owned(), vec![9]).await.unwrap();
    assert!(winner.commit().await.unwrap().is_some());

    // The buffer still has a Locked entry, but it cannot authorize a write.
    stale.batch_mutate_locked([put(key, 8)]).unwrap();
    assert!(stale.commit().await.is_err());
    let mut check = client.begin_pessimistic().await.unwrap();
    assert_eq!(
        check.get_for_update(key.to_owned()).await.unwrap(),
        Some(vec![9])
    );
    check.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires isolated TiKV and expiration of a real 20s pessimistic lock"]
async fn orphan_secondary_after_expired_primary_is_replaced() {
    let client = connect().await;
    // tests/stack.py --split puts these on opposite sides of the 02 boundary.
    let primary = b"\x01\xfforphan".to_vec();
    let secondary = b"\x02\xfforphan".to_vec();
    let options = TransactionOptions::new_pessimistic()
        .heartbeat_option(HeartbeatOption::NoHeartbeat)
        .drop_check(CheckLevel::Warn);
    let mut abandoned = client.begin_with_options(options).await.unwrap();
    abandoned.get_for_update(primary.clone()).await.unwrap();
    abandoned.get_for_update(secondary.clone()).await.unwrap();
    drop(abandoned);
    tokio::time::sleep(Duration::from_secs(21)).await;

    // Clearing the expired primary in its Region can leave a pessimistic
    // secondary in another Region without a primary or a rollback record.
    let mut winner = client.begin_pessimistic().await.unwrap();
    winner.put(primary.clone(), vec![9]).await.unwrap();
    assert!(winner.commit().await.unwrap().is_some());
    let mut next = client.begin_pessimistic().await.unwrap();
    assert_eq!(next.get_for_update(secondary.clone()).await.unwrap(), None);
    next.put(secondary.clone(), vec![7]).await.unwrap();
    assert!(next.commit().await.unwrap().is_some());
    let mut check = client.begin_pessimistic().await.unwrap();
    assert_eq!(check.get_for_update(primary).await.unwrap(), Some(vec![9]));
    assert_eq!(
        check.get_for_update(secondary).await.unwrap(),
        Some(vec![7])
    );
    check.rollback().await.unwrap();
}

// On a current-thread runtime the spawned secondary commit cannot run
// before block_on returns. Drop the runtime to leave real secondary locks.
#[test]
#[ignore = "requires isolated TiKV via tests/stack.py"]
fn snapshot_cleanup_is_scoped_to_committed_keys() {
    use std::sync::Arc;
    use tikv_client::transaction::ReadLocks;

    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    let keys = ["secondary:a", "secondary:b", "secondary:c"];
    let before = runtime().block_on(async {
        let client = connect().await;
        let mut tx = client.begin_pessimistic().await.unwrap();
        tx.put("secondary:primary".to_owned(), vec![1])
            .await
            .unwrap();
        for k in keys {
            tx.put(k.to_owned(), vec![42]).await.unwrap();
        }
        let before = client.current_timestamp().await.unwrap();
        assert!(tx.commit().await.unwrap().is_some());
        before
    });

    runtime().block_on(async {
        let client = connect().await;
        let locks = Arc::new(ReadLocks::new(true));
        let options = TransactionOptions::new_optimistic().read_only();
        let mut now = client
            .snapshot(client.current_timestamp().await.unwrap(), options.clone())
            .with_read_locks(locks.clone());
        assert_eq!(now.get(keys[0].to_owned()).await.unwrap(), Some(vec![42]));
        assert_eq!(locks.counts(), (1, 1, 1));
        // Two more keys of the same committed transaction, same Region.
        let rest = now
            .batch_get(keys[1..].iter().map(|k| k.to_string()))
            .await
            .unwrap()
            .map(|pair| pair.1)
            .collect::<Vec<_>>();
        assert_eq!(rest, [vec![42], vec![42]]);
        let (checks, resolves, points) = locks.counts();
        assert!((2..=3).contains(&checks));
        assert_eq!((resolves, points), (3, 3));
        let mut old = client.snapshot(before, options).with_read_locks(locks);
        assert_eq!(
            old.batch_get(keys.map(str::to_owned))
                .await
                .unwrap()
                .count(),
            0
        );
    });
}

#[tokio::test]
#[ignore = "requires isolated TiKV and expiration of real pessimistic locks"]
async fn expired_secondaries_do_not_release_a_live_neighbor() {
    let client = connect().await;
    let first = "relay:live";
    let mut live = client.begin_pessimistic().await.unwrap();
    live.get_for_update(first.to_owned()).await.unwrap();
    live.get_for_update("relay:guard".to_owned()).await.unwrap();

    // Simulate multiple killed workers. Their queue roots and metadata
    // stripes share a Region, but each belongs to a different transaction.
    let mut victims = Vec::new();
    for i in 0..6 {
        let options = TransactionOptions::new_pessimistic()
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(CheckLevel::Warn);
        let mut tx = client.begin_with_options(options).await.unwrap();
        let root = format!("relay:queue:{i}");
        tx.get_for_update(format!("{root}:stripe")).await.unwrap();
        tx.get_for_update(root.clone()).await.unwrap();
        tx.get_for_update(format!("{root}:receipt")).await.unwrap();
        victims.push(root);
    }
    tokio::time::sleep(Duration::from_secs(21)).await;
    for root in victims {
        let mut next = client.begin_pessimistic().await.unwrap();
        for key in [root.clone(), format!("{root}:receipt")] {
            let value =
                tokio::time::timeout(Duration::from_secs(10), next.get_for_update(key.clone()))
                    .await
                    .expect("expired secondary stayed locked")
                    .unwrap();
            assert!(value.is_none());
            next.batch_mutate_locked([put(&key, 7)]).unwrap();
        }
        assert!(next.commit().await.unwrap().is_some());
    }

    // Keep the live transaction beyond the original TTL. A competing
    // request must still wait for it and the server must accept its prewrite.
    let mut other = client.begin_pessimistic().await.unwrap();
    {
        let wait = other.get_for_update("relay:guard".to_owned());
        tokio::pin!(wait);
        assert!(tokio::time::timeout(Duration::from_millis(500), &mut wait)
            .await
            .is_err());
        use tikv_client::TimestampExt;
        live.batch_mutate_locked([put(first, 8), put("relay:guard", 9)])
            .unwrap();
        let start = live.start_timestamp().version();
        let commit = live.commit().await.unwrap().unwrap().version();
        // A contender with an older for-update timestamp can legitimately
        // conflict with the exact transaction that just committed.
        match wait.await {
            Ok(value) => assert_eq!(value, Some(vec![9])),
            Err(e) => expect_live_conflict(e, b"relay:guard", start, commit),
        }
    }
    other.rollback().await.unwrap();
    let mut check = client.begin_pessimistic().await.unwrap();
    assert_eq!(
        check.get_for_update(first.to_owned()).await.unwrap(),
        Some(vec![8])
    );
    assert_eq!(
        check
            .get_for_update("relay:guard".to_owned())
            .await
            .unwrap(),
        Some(vec![9])
    );
    check.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a private TiKV and real pessimistic lock expiration"]
async fn independent_expired_locks_cannot_strand_a_recovery_transaction() {
    let client = connect().await;
    // One transaction can visit stripe, data, version, root and header
    // separately. Independent abandoned transactions ensure a Region scan
    // for the first lock cannot accidentally release the remaining locks.
    let keys: Vec<_> = [1u8, 2, 8, 1, 4, 3]
        .into_iter()
        .enumerate()
        .map(|(i, space)| format!("{}recovery:{i}", char::from(space)))
        .collect();
    let mut live = client.begin_pessimistic().await.unwrap();
    live.get_for_update("recovery:live".to_owned())
        .await
        .unwrap();
    for key in &keys {
        let opts = TransactionOptions::new_pessimistic()
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(CheckLevel::Warn);
        let mut abandoned = client.begin_with_options(opts).await.unwrap();
        abandoned.get_for_update(key.clone()).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(21)).await;

    let mut next = client
        .begin_with_options(TransactionOptions::new_pessimistic().drop_check(CheckLevel::Warn))
        .await
        .unwrap();
    // This is the unmodified module request deadline, including all locks.
    tokio::time::timeout(Duration::from_secs(5), async {
        for key in &keys {
            assert_eq!(next.get_for_update(key.clone()).await.unwrap(), None);
        }
    })
    .await
    .expect("unresolved abandoned lock set at the module deadline");

    // Even after orphan resolution, a live owner still protects the key.
    {
        let waiter = next.get_for_update("recovery:live".to_owned());
        tokio::pin!(waiter);
        assert!(
            tokio::time::timeout(Duration::from_millis(300), &mut waiter)
                .await
                .is_err()
        );
        live.rollback().await.unwrap();
        assert_eq!(waiter.await.unwrap(), None);
    }
    next.batch_mutate_locked(keys.iter().map(|k| put(k, 18)))
        .unwrap();
    assert!(next.commit().await.unwrap().is_some());
    let mut observer = client.begin_pessimistic().await.unwrap();
    for key in keys {
        assert_eq!(observer.get_for_update(key).await.unwrap(), Some(vec![18]));
    }
    observer.rollback().await.unwrap();
}

#[tokio::test]
#[ignore = "requires a private TiKV and real pessimistic lock expiration"]
async fn one_batch_rechecks_expired_locks_without_taking_a_live_key() {
    let client = connect().await;
    // Keep all contenders on one Region. Each abandoned transaction has a
    // different start version so resolving one cannot clean its neighbors.
    let keys: Vec<_> = (0..7).map(|i| format!("batch-recovery:{i}")).collect();
    let mut live = client.begin_pessimistic().await.unwrap();
    live.get_for_update(keys[6].clone()).await.unwrap();
    for key in &keys[..6] {
        let options = TransactionOptions::new_pessimistic()
            .heartbeat_option(HeartbeatOption::NoHeartbeat)
            .drop_check(CheckLevel::Warn);
        let mut abandoned = client.begin_with_options(options).await.unwrap();
        abandoned.get_for_update(key.clone()).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(21)).await;
    let mut next = client
        .begin_with_options(TransactionOptions::new_pessimistic().drop_check(CheckLevel::Warn))
        .await
        .unwrap();
    // A single request is reissued by ResolveLock. No outer call rebuilding
    // this transaction's lock plan will observe the first confirmed rollback.
    {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let batch = next.batch_get_for_update(keys.clone());
        tokio::pin!(batch);
        assert!(
            tokio::time::timeout(Duration::from_millis(1700), &mut batch)
                .await
                .is_err()
        );
        live.rollback().await.unwrap();
        let values = tokio::time::timeout_at(deadline, batch)
            .await
            .expect("same-shard orphan batch stranded at the module deadline")
            .unwrap();
        assert!(values.is_empty());
    }
    next.batch_mutate_locked(keys.iter().map(|k| put(k, 21)))
        .unwrap();
    assert!(next.commit().await.unwrap().is_some());
    let mut observer = client.begin_pessimistic().await.unwrap();
    for key in keys {
        assert_eq!(observer.get_for_update(key).await.unwrap(), Some(vec![21]));
    }
    observer.rollback().await.unwrap();
}

fn expect_live_conflict(error: tikv_client::Error, key: &[u8], start: u64, commit: u64) {
    use tikv_client::Error;
    match error {
        Error::PessimisticLockError {
            inner,
            success_keys,
        } => {
            assert!(success_keys.is_empty());
            let Error::MultipleKeyErrors(errors) = *inner else {
                panic!("expected a key conflict");
            };
            let [Error::KeyError(err)] = errors.as_slice() else {
                panic!("expected a single key error");
            };
            let conflict = err.conflict.as_ref().expect("expected a write conflict");
            assert_eq!(conflict.key, key);
            assert_eq!(
                (conflict.conflict_ts, conflict.conflict_commit_ts),
                (start, commit)
            );
        }
        e => panic!("unexpected lock error {e:?}"),
    }
}

#[tokio::test]
#[ignore = "requires a private TiKV and real pessimistic lock expiration"]
async fn one_abandoned_transaction_leaves_a_batch_beside_a_live_writer() {
    use tikv_client::{KvPair, TimestampExt};
    let client = connect().await;
    let keys: Vec<_> = (0..8).map(|i| format!("roster-recovery:{i}")).collect();
    let guard = &keys[7];
    let mut live = client.begin_pessimistic().await.unwrap();
    live.get_for_update(guard.clone()).await.unwrap();
    // Unlike the independent-orphans case, these locks all share a primary.
    let options = TransactionOptions::new_pessimistic()
        .heartbeat_option(HeartbeatOption::NoHeartbeat)
        .drop_check(CheckLevel::Warn);
    let mut abandoned = client.begin_with_options(options).await.unwrap();
    abandoned
        .batch_get_for_update(keys[..7].to_vec())
        .await
        .unwrap();
    drop(abandoned);
    tokio::time::sleep(Duration::from_secs(21)).await;

    let mut next = client.begin_pessimistic().await.unwrap();
    {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let batch = next.batch_get_for_update(keys.clone());
        tokio::pin!(batch);
        assert!(
            tokio::time::timeout(Duration::from_millis(1700), &mut batch)
                .await
                .is_err()
        );
        live.batch_mutate_locked([put(guard, 21)]).unwrap();
        let start = live.start_timestamp().version();
        let commit = live.commit().await.unwrap().unwrap().version();
        match tokio::time::timeout_at(deadline, batch)
            .await
            .expect("batch stuck")
        {
            Ok(values) => assert_eq!(values, [KvPair(guard.clone().into(), vec![21])]),
            Err(e) => expect_live_conflict(e, guard.as_bytes(), start, commit),
        }
    }
    next.rollback().await.unwrap();
    let mut observer = client.begin_pessimistic().await.unwrap();
    assert_eq!(
        observer.batch_get_for_update(keys.clone()).await.unwrap(),
        [KvPair(guard.clone().into(), vec![21])]
    );
    observer.rollback().await.unwrap();
}
