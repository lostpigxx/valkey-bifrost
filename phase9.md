# P9 五类型键空间与正确性验收

基线 `a690af7`。仅用本机临时 Valkey、PD、TiKV，沿用悲观事务、锁后当前读和 PD 时间、owner/epoch 校验、服务端预写检查、同键队列、版本缓存和提交确认。所有命令限定 DB 0、同一槽。

## P9.0 统一五种类型的整键读取、覆盖和版本推进

- MGET 和 MSET 复用集合事务计划。按同一视图核验授权、02、04 和 TTL。按键去重加锁，同分区推进累积，内存同步回收旧代，TiKV 留给带锁清理。保留已有编码。
- `cargo test --locked --lib` 30 项通过。首次编译发现与 Set 的方法同名，改为 live_key 后复验通过。`python3 tests/multi.py` 两后端各通过 160 笔原子写和 160 次快照读。`python3 tests/stack.py --split cargo test --locked --lib multi_ -- --ignored` 两项通过。另用 `python3 tests/p9_keys.py` 的 overwrite 验证五类型读取及覆盖清除 TTL，内存及跨 Region TiKV 均通过。
