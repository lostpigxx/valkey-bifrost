# P7 有序集合正确性验收

基线 `d1ee02f`。只用本地隔离实例。本文记录每一步实际检查的范围。故障下未获确认的写入不能据此判定失败。

## P7.0 崩溃后初始锁冲突处理与 ZSet 双索引编码

- fault 模块执行 `python3 tests/p7_recovery.py`。在跨 Region 的 SMOVE 暂存后杀进程，立即单发独立 SADD，45s 请求期限下原先因 20s 遗留悲观锁返回 ResolveLockError。只在初始锁阶段识别纯悲观锁冲突，成功回滚后按原预算重新取锁。修复后单发通过，原键、目标、结果、revision 均正确，另跑原 13 个提交故障场景通过。无法证明与 P6 偶发失败同源。短期限仍可能超时，不改变 UNKNOWN 或提交重试规则。
- `cargo test --locked --lib` 29 通过，16 个依赖集群的用例由集成脚本运行。检查 65536 次固定序列浮点位模式、非规范编码、无穷、极小值、二进制同分顺序与前缀。05 的值和 06 的键均用同一规范编码。

## P7.1 ZSet 增删、计数、成员分数与共享悲观写计划

- debug 模块执行 `python3 tests/p7_zset.py` 和 `python3 tests/p6_set.py`。内存与跨 Region TiKV 均通过。覆盖空成员、二进制、重复成员、RESP2/3、1024 上限、错误批次不写及旧 Set 回归。Clippy 全目标拒绝警告通过。
- 写前锁定元数据与对象头，按新快照发现索引，再逐批锁后当前读。输出键补锁后重新取 PD 时间计算。05/06 和头、版本同事务变更。

## P7.2 ZADD 条件更新、顺序计数与 INCR

- `tests/p7_zset.py` 的 options 在两后端通过。对照原生 Valkey，CH 按输入顺序累计实际变化，包括重复成员。NX、XX、GT、LT 检查旧值与增量计算后的值。验证选项冲突、未命中空回复、零增量和正负无穷相加失败不落盘。

## P7.3 ZSet 排名、分数区间和二进制字典序查询

- 两后端执行 `tests/p7_zset.py` 的 ranges，与本机 Valkey 9.1 对照正反排名、分数、负下标、开闭端点、LIMIT 和 RESP2/3。初次发现 WITHSCORE 未命中时 RESP2 需要 null array，修复客户端误读及模块返回后增加原始帧断言，重跑通过。BYLEX 按成员字节序，同分集合用于兼容验证。

## P7.4 ZINCRBY 原子浮点回执与 BR.RESULT

- `tests/p7_zset.py` 的 increments 与 `python3 tests/receipts.py` 均在两后端通过。12 路相同 ID 只计一次，等价分数文本命中，换命令、成员、增量冲突，过期拒绝，覆盖成 String 仍可查询，NaN 不留回执。旧整数回执并发和断连回归通过。ZINCRBY 的断点及选主在 P7.9 执行。

## P7.5 ZSCAN 版本游标与原子范围删除

- `tests/p7_zset.py` 的 scan_trim 通过内存和跨 Region TiKV。RESP2/3 的游标、成员和分数字符串均验证。覆盖 MATCH、分页无重漏、更新后拒绝旧游标、开闭区间、负排名、空范围和删空后类型消失。

## P7.6 同槽 ZSet 集合运算与原子 STORE

- `tests/p7_zset.py` 的 algebra 在两后端对照原生通过。ZUNION、ZINTER、ZDIFF、ZINTERCARD 和三个 STORE，Set 隐式分数 1，重复源的独立权重，SUM/MIN/MAX，LIMIT，动态键位置，跨槽拒绝和目标与源重叠。错误时保留目标值和 TTL，成功替换清 TTL，空输出删除目标。

## P7.7 ZSet 版本缓存、整键过期与两类索引回收

- fault 模块 `tests/p7_zset.py` 的 lifetime 及 `python3 tests/p7_lifecycle.py` 通过。包括类型隔离、TTL 保留与更新、缓存负结果、覆盖、授权转移、锁前变化和补锁时源过期。晚到的旧缓存填充不遮蔽新分数。过期候选被 Hash 替换后只回收旧代 05/06，未改变新对象和 revision。

## P7.8 混合归档 v4 与按槽只读一致性检查

- fault 模块 `python3 tests/p7_restore.py` 通过 v3 升级、混合类型导出、丢失导入确认后只读 verify、全新集群恢复及逐字节再导出。22 份重新计算 CRC 的损坏输入全部被 verify 与 import 拒绝，目标仍为空。检查 05/06 双向对应、数量、字节、槽、授权与回执。旧代记录独立计数。
- `python3 tests/stack.py cargo test --locked --lib audit_missing_or_orphan_index_is_read_only -- --ignored` 在集成回归中通过。真实 TiKV 上分别移除有效反向记录、添加孤立反向记录，连续检查均拒绝且 revision 不变。检查不修复数据。
### 浮点回执的版本边界

独立执行 `python3 tests/p7_revision.py`，在隔离 TiKV 中从分区版本上限前两步开始。首次带 ID 的零增量曾保存回执但未推进分区版本。修复后即使分数因零增量或舍入不变，新回执也会推进一次版本。无 ID 的零增量不产生额外变更。上限处旧回执可查询和恢复，冲突拒绝，新写入不留下回执。专项复跑通过。
