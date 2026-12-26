# Bifrost changes to tikv-client 0.4.0

Source is the crates.io release of [tikv-client 0.4.0](https://crates.io/crates/tikv-client/0.4.0), Apache-2.0. The original crate checksum from Cargo.lock is `c62c2bb14a0b248e1d03a9357fac74b148edfc6190fbb04cc7c332eb50d7995d`. We keep the library sources and LICENSE. Cargo.toml comes from Cargo.toml.orig with the workspace, dev dependencies and test target omitted. This copy is built as a path dependency. Never edit the registry cache.

- `src/proto.rs` allows unused generated protobuf types for local builds.
- `src/transaction/buffer.rs` recognizes only explicit Locked entries of a pessimistic transaction.
- `src/transaction/transaction.rs` adds `batch_mutate_locked`. It checks the active state and **all** encoded keys before changing the buffer. A missing lock rejects the whole call. The original `batch_mutate` is unchanged. Original server-side prewrite checks, heartbeat, timestamp and rollback rules remain in force.
- `src/transaction/mod.rs` and `transaction.rs` expose per-call `CommitStats`. The existing commit flow records elapsed prewrite and primary time, prewrite response count and the actual 1PC branch. No background task, shared counters or retry logic is added.

- `Snapshot::with_read_locks` passes an opt-in policy through Get and BatchGet plans. Only normal committed Put/Del/Insert locks use an explicit encoded key on ResolveLock. A point resolution never populates the transaction's cleaned-Region set. Retries re-route that key, and the read repeats at the original timestamp. Live, rolled-back, file and async-commit locks retain the original behavior. Write plans and snapshots without the policy use the upstream path. ReadLocks counts logical checks and resolve operations, excluding internal retries.
- `src/transaction/lock.rs` recognizes a single `CheckTxnStatus` error containing only `TxnNotFound` for the requested start timestamp and primary, whether wrapped by the shard handler or by error extraction. This restores the existing TTL and server recheck path for orphaned secondary locks. A missing primary alone never establishes rollback. If the explicit rollback-if-missing recheck also fails, propagate the error. See the [cross-Region regression](../../tests/locked.rs).

- The opt-in `fault-injection` feature adds disposable process barriers at commit boundaries, suppressed primary acknowledgements and a split secondary commit for [Phase 4](../../phase4.md). Never enable this feature for deployed binaries.
- `TransactionClient::cluster_id` exposes the PD cluster identity already checked at connection time for binding Bifrost version tokens. No extra RPC is sent.
- `TransactionClient::gc_safe_point` reads PD's global GetGCSafePoint through the existing PD connection, header checks and retry machinery. Maintenance scans use it to reject expired snapshots. The only test advancing GC owns a separate disposable cluster.

During upgrades, diff these sources against the published crate and review the buffer transitions on partial lock failure, `DoPessimisticCheck`, primary selection and 1PC fallback. Run the isolated TiKV tests including [expired lock rejection](../../tests/locked.rs).
