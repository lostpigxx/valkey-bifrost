# P7 有序集合正确性验收

基线 `d1ee02f`。只用本地隔离实例。本文记录每一步实际检查的范围。故障下未获确认的写入不能据此判定失败。

在 [README](README.md#正确性验收) 所列工具就绪后，从仓库根目录执行 `bash tests/phase7.sh`。脚本重建 release 和 fault 两套模块，清空外部测试端点配置，按测试启动临时进程。分项复现时按脚本设置对应的 `BIFROST_MODULE`，不要把带故障断点的构建加载到现有实例。运行命令、ID 规则和恢复步骤见 [ZSet 使用说明](README.md#zset-有序集合)，物理布局见[架构说明](architecture.md#数据模型)。

## 设计边界

- [协议解析](src/protocol/zset.rs)在提交前完成参数、分数、冲突选项和同槽检查。分数允许显式无穷，十进制溢出、非零值下溢成零、NaN 以及非规范持久化编码均拒绝。增量相加得到 NaN 时不写数据。集合聚合遇到未定义的乘积或和按零处理。
- [集合写入](src/storage/collection.rs)共用队列、授权检查、悲观当前读和确认路径。事务内先锁元数据、数据和头，再锁源索引。补锁后重新取 PD 时间核对 TTL。服务端预写检查和提交确认保持启用。内存后端在互斥区内使用同一份变更计划。
- [ZSet](src/storage/collection/zset.rs)保留两个方向的索引。一个成员只能有一个当前分数，反向行必须为空值。读范围和集合运算核对两边后按分数与成员排序。单键编辑保留 TTL，STORE 覆盖整个目标。单键和每个 STORE 结果最多 1024 项，单个成员最多 1024 字节，每次最多 16 对或 16 个源键。
- [回执](src/storage/receipt.rs)以槽、逻辑键、截止时间和二进制 nonce 定位，身份绑定命令、成员和规范分数。授权先于回执读取，回执先于当前业务类型检查，键改类型后仍可恢复旧结果。原 ID 过期需对账。ZADD INCR 没有回执。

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

## P7.9 ZSet 原生差分、并发历史、跨 Region 与三副本故障验收

### 分项结果

| 本地入口 | 结果 |
| --- | --- |
| [命令测试](tests/p7_zset.py) | 20 条 BR.Z 命令，内存与临时跨 Region TiKV 均通过。包括批量错误原子性、容量上限、RESP2/3、同一连接 70 条流水线读写及超限 STORE 保留原目标。README 示例另用真实 valkey-cli 核对分数、回执和同分顺序 |
| [原生差分](tests/p7_diff.py) | 以本机 Valkey 9.1 原生命令为对照，种子 7902 和 7903，每个后端每种协议 320 步，共 1280 步。每步比较回复和三个键的完整状态，全部通过 |
| [并发历史](tests/p7_history.py) | 种子 790，两个 Valkey 进程、四条连接，分别切分元数据、05 成员和 06 分数索引。64 组、1024 个事件全部存在合法串行顺序。覆盖同 ID 递增、条件更新、重叠 STORE、范围删除、快照交集、缓存和结果查询。两组错误历史被模型拒绝 |
| [版本极限](tests/p7_revision.py)、[生命周期](tests/p7_lifecycle.py) | 回执单独推进版本通过。写入暂存后断开客户端，先查到空结果，解除断点后确认 8.25，再用原 ID 恢复，未重复计分 |
| [崩溃后续写](tests/p7_recovery.py)、[提交断点](tests/p7_faults.py) | 遗留悲观锁后的独立 SADD 和旧 Set 的 13 个断点通过。ZSet 在单 Region 一阶段提交和跨 Region 的锁后、暂存后、预写后、丢失确认、主键提交后、部分次级提交后共 13 例通过。检查业务数据、双向索引、回执、缓存、TTL、revision 和后续独立写入 |
| [混合归档](tests/p7_restore.py) | 从旧归档升级到 v4，恢复授权、过期时间与四类数据，验证 UNKNOWN 后的目标快照与原文件逐字节一致，22 份损坏文件均被拒绝 |
| 三投票副本 | 在主键 Commit 请求在途时暂停多数派，客户端收到 UNKNOWN，恢复后查到 5.5 的回执和 5.5 的分数。另一次杀掉主副本触发选主，同样收到 UNKNOWN，恢复后回执为空且分数仍为 4。每次都独立检查数据与索引，未依据空回执重放写入 |

### 最终本地回归

浮点回执修复后重新执行下列命令，退出码全部为 0。未使用 GitHub Actions。单测 29 项通过，17 个需要 TiKV 的库测试在普通与切分环境分别通过。P4 种子 460 共 4096 步、32 次故障。P5 和 P6 各通过 2000 步原生差分及 64 组并发历史，并完成各自的故障与恢复演练。

```sh
bash tests/correctness.sh
python3 tests/leader.py
bash tests/phase4.sh --seed 460 --rounds 32 --steps 128
bash tests/phase5.sh
bash tests/phase6.sh
bash tests/phase7.sh
```

### 未覆盖风险

- 本机进程、回环网络与临时磁盘验证不覆盖多机分区、整机掉电或磁盘介质故障。有限种子、并发历史和浮点样本无法穷举所有调度、舍入及不同平台的解析差异。BYLEX 只对同分集合验证原生兼容性。
- 检查使用单快照并沿用 64 MiB 和 65536 条当前物理记录的归档限制。旧代索引只校验可识别的格式和代次，不能复原历史头部。检查不提供自动修复。CRC 和结构检查不能识别所有内部一致的业务数据篡改。
- 短期限仍可能在遗留锁释放前结束。未带 ID 的写入、已过期的回执、断连或 UNKNOWN 需要按实际状态对账。未扩展到跨槽事务、阻塞弹出或自动故障转移。
