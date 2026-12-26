# P9 五类型键空间与正确性验收

基线 `a690af7`。仅用本机临时 Valkey、PD、TiKV，沿用悲观事务、锁后当前读和 PD 时间、owner/epoch 校验、服务端预写检查、同键队列、版本缓存和提交确认。所有命令限定 DB 0、同一槽。

## P9.0 统一五种类型的整键读取、覆盖和版本推进

- MGET 和 MSET 复用集合事务计划。按同一视图核验授权、02、04 和 TTL。按键去重加锁，同分区推进累积，内存同步回收旧代，TiKV 留给带锁清理。保留已有编码。
- `cargo test --locked --lib` 30 项通过。首次编译发现与 Set 的方法同名，改为 live_key 后复验通过。`python3 tests/multi.py` 两后端各通过 160 笔原子写和 160 次快照读。`python3 tests/stack.py --split cargo test --locked --lib multi_ -- --ignored` 两项通过。另用 `python3 tests/p9_keys.py` 的 overwrite 验证五类型读取及覆盖清除 TTL，内存及跨 Region TiKV 均通过。

## P9.1 多键 EXISTS 快照与同槽 DEL 原子删除

- 扩展至 1～16 个键。单键仍走原路径。多键 EXISTS 按输入重复计数，DEL 每个不同键仅处理一次，沿用旧 DEL 对缺失键也推进版本的规则。Valkey 路由声明包含每个键，旧跨槽非法用例改为验证 CROSSSLOT。
- 30 项库单测和 `tests/p9_keys.py` 的 bulk 两后端通过。覆盖二进制、空键、五类型混合、过期、重复、数量边界和跨槽无部分删除。

## P9.2 同槽 MSETNX 全部不存在时原子写入

- 1～16 对，沿用 MSET 的单值和总量限制。锁后在原视图检查全部名称，冲突返回 0 且不修改数据。重复键取末次输入值，写入清除已过期目标的 TTL。
- 30 项库单测和 `tests/p9_keys.py` 的 conditional 两后端通过。与本机 Valkey 9.1 对照重复键。五类型分别作为冲突键，过期后允许重建。8 路正反键序竞争恰好一次成功，两个键都属于同一赢家。
