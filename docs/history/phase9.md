# P9 五类型键空间与正确性验收

基线 `a690af7`。仅用本机临时 Valkey、PD、TiKV，沿用悲观事务、锁后当前读和 PD 时间、owner/epoch 校验、服务端预写检查、同键队列、版本缓存和提交确认。所有命令限定 DB 0、同一槽。

## 本地复现

准备 [README 中的本地工具](../../README.md#正确性验收)，从仓库根目录运行 `bash tests/phase9.sh`。脚本分别构建正常 release 模块和仅供本地断点测试的 fault 模块。所有 Valkey、PD 和 TiKV 实例均用临时目录和回环端口。每次重新创建集群，禁止将故障脚本指向现有服务。分项执行时先按脚本指定对应的 `BIFROST_MODULE`。

[使用与恢复结果](../../README.md#同槽键空间操作) · [事务设计](../../architecture.md#同槽整键读写) · [扫描设计](../../architecture.md#槽内遍历) · [整键操作](../../src/storage/collection/keys.rs) · [回执](../../src/storage/receipt/keys.rs)

## P9.0 统一五种类型的整键读取、覆盖和版本推进

- MGET 和 MSET 复用集合事务计划。按同一视图核验授权、02、04 和 TTL。按键去重加锁，同分区推进累积，内存同步回收旧代，TiKV 留给带锁清理。保留已有编码。
- `cargo test --locked --lib` 30 项通过。首次编译发现与 Set 的方法同名，改为 live_key 后复验通过。`python3 tests/multi.py` 两后端各通过 160 笔原子写和 160 次快照读。`python3 tests/stack.py --split cargo test --locked --lib multi_ -- --ignored` 两项通过。另用 `python3 tests/p9_keys.py` 的 overwrite 验证五类型读取及覆盖清除 TTL，内存及跨 Region TiKV 均通过。

## P9.1 多键 EXISTS 快照与同槽 DEL 原子删除

- 扩展至 1～16 个键。单键仍走原路径。多键 EXISTS 按输入重复计数，DEL 每个不同键仅处理一次，沿用旧 DEL 对缺失键也推进版本的规则。Valkey 路由声明包含每个键，旧跨槽非法用例改为验证 CROSSSLOT。
- 30 项库单测和 `tests/p9_keys.py` 的 bulk 两后端通过。覆盖二进制、空键、五类型混合、过期、重复、数量边界和跨槽无部分删除。

## P9.2 同槽 MSETNX 全部不存在时原子写入

- 1～16 对，沿用 MSET 的单值和总量限制。锁后在原视图检查全部名称，冲突返回 0 且不修改数据。重复键取末次输入值，写入清除已过期目标的 TTL。
- 30 项库单测和 `tests/p9_keys.py` 的 conditional 两后端通过。与本机 Valkey 9.1 对照重复键。五类型分别作为冲突键，过期后允许重建。8 路正反键序竞争恰好一次成功，两个键都属于同一赢家。

## P9.3 五类型 RENAME 与 RENAMENX 同槽原子重命名

- 锁定分区、业务键、槽根和头部后，用新快照枚举源代，并用悲观当前读取得全部行。验证计数、字节数、ZSet 双索引和列表位置，以目标新版本生成新代。等待补锁后重新取 PD 时间判断两端 TTL。绝对期限原样移交，03 回执不迁移。编码变更的键值总量上限 6 MiB，超限整笔拒绝。
- 首次构建发现范围过滤器多一层引用，修复后 30 项单测通过。`tests/p9_keys.py` 的 rename 在双后端逐次对照 Valkey，每个命令覆盖 25 种源目标组合及 5 种目标缺失，另测过期目标、同键、空源、二进制和跨槽。

## P9.4 COPY 和 REPLACE 的独立副本与目标覆盖

- `tests/p9_keys.py` 的 copy 在两个后端通过。普通和 REPLACE 各与原生对照 25 种源目标组合、5 种缺失目标以及同键和空源。核对 TTL 范围，分别修改五种源、让源到期、重建再删除副本，另一端内容不变。只支持 DB 0，不接受 DB 参数。30 项库测试通过。

## P9.5 按槽分页扫描、类型过滤与交接游标校验

- SLOTSCAN 使用路由键所在的完整槽。每页最多取 64 条 02 候选，再用同一快照读 01、02、04，检查 GC 安全点。游标保存最后一个候选键，绑定槽、owner/epoch 和过滤条件，可改变 COUNT。校验码仅检测误用，授权来自每页实际检查。要求可读全部键名。静态数据一次遍历不重不漏，变更下逐页单调向前，前方新键可能出现，已过位置不回头。
- Clippy 全目标和 `python3 tests/p9_scan.py` 两后端通过，覆盖 RESP2/3、空键、最长键、前缀与二进制、五类型、空页、过滤、删除游标键后继续、过期、改动游标、跨槽、受限账号拒绝。交接与翻页中写入见 P9.7。

## P9.6 整键操作事务回执、结果查询与归档 v6

- 变长命令 BR.DELID、BR.MSETNXID 将 ID 放在首个键之前。RENAME、RENAMENX、COPY 可加尾部 ID。按原始首键定位，03 使用 FFFC 标记，精确记录操作、参数顺序、重复键和二进制内容。业务与回执同时提交。成功的无变化操作也保存结果，语法错误和缺源的 RENAME 不留回执。含新回执时使用 BFRST006。
- 两后端运行 `python3 tests/p9_receipts.py` 和旧 `tests/receipts.py` 通过。重命名、复制和删除不迁移或抹掉旧 ID。核对同名重建、冲突、条件返回 0、过期拒绝、路由键和 8 路并发恢复。全目标 Clippy、30 项库测试和 fault 构建通过。

## P9.7 整键生命周期、事务容量边界与五类型恢复演练

- fault 模块 `tests/p9_lifecycle.py` 通过。验证跨进程缓存、锁前更新、补锁时源过期、锁定后目标过期、旧代候选遇重建、分页中删除和类型变更、过期回执回收、断连及交接。旧节点 FENCED，新节点拒绝旧游标并能查询提交结果。
- `tests/p9_limits.py` 两后端通过。新增回执计入 6 MiB 限额，超限批写和长键目标拒绝后原数据不变、无回执。800 个 ZSet 成员迁移到短键成功。真实 TiKV 同分区两键恰达 u64 版本上限，旧 ID 可恢复，新写溢出不生效。
- fault 模块 `tests/p9_restore.py` 通过。五类型从 v5 升至 v6，15 条旧代记录清理后快照不变。45 份重算 CRC 的错误输入均被 verify 和 import 拒绝，目标保持为空。导入丢失确认后核对目标，检查授权、版本、绝对 TTL、新旧回执、重导出逐字节一致及仅剩回执的版本。

## P9.8 五类型混合差分与跨进程线性一致性验证

P17 回归中，差分逐项比对均已通过，末尾按固定 Region 列表判定的断言失败。长序列可能触发 TiKV 继续切分。现与 P10 模型共用 [指定边界检查](../../tests/regions.py)，保留启动时精确切分和结束时 01 元数据与 02 数据的分隔边界，允许额外切分并打印实际边界。重跑 10,000 步全部通过。

- release 模块 `python3 tests/p9_diff.py` 通过。内存和跨 Region TiKV 分别用 RESP2、RESP3 对照原生 Valkey，种子 9902、9903，每组 2500 步。共 10000 步逐次核对响应、三个键的类型、内容和 TTL 状态。随机数覆盖五类型、条件写、重命名、复制、批量读取和删除。
- `python3 tests/p9_history.py` 在两个 Valkey 进程、四条连接上通过。种子 990，25 种源目标初态循环，256 组共 4096 个事件满足独立状态机的实时先后约束。覆盖同 ID 复制、反向重命名、批量删除、条件写、快照读和查询。两条故意错误的历史被拒绝。

## P9.9 键空间提交断点、集群路由和三副本故障验收

- `python3 tests/stack.py --split python3 tests/p9_cluster.py` 通过。真实三主节点路由验证 MOVED、ASK、多键位置、前置 ID 不参与路由、跨槽拒绝、授权交接、旧游标失效和原 ID 恢复。README 中的新示例也在独立内存实例通过 valkey-cli 核对。
- `tests/p9_faults.py` 使用 42 个独立槽。DELID、MSETNXID、RENAME、RENAMENX、COPY、COPY REPLACE 各覆盖单 Region 提交和跨 Region 的加锁、暂存、预写、丢失确认、主键提交、部分次级提交，42/42 通过。恢复后从缓存实例和新实例确认源目标完整内容、所见键名、TTL、回执、版本和旧代数量，再核对后续独立写入。
- 三副本失去多数派时 RENAME 返回 UNKNOWN，恢复后为 COMMITTED 和 OK。切主时 COPY REPLACE 返回 UNKNOWN，恢复后为 MISSING，双端保留原状。两次观察均符合允许的状态。不同故障时序可以得到不同结果。MISSING 只反映当前快照，不能据此认定写入失败。

## 全量本地回归

以下套件最终均以退出码 0 完成。格式检查、全目标 Clippy、30 项库测试通过，18 项依赖真实 TiKV 的库测试在普通和切分 Region 的临时集群各通过一次。P4 覆盖 4096 步和 32 次故障注入。全程未使用 GitHub Actions。

```bash
bash tests/correctness.sh && python3 tests/leader.py
bash tests/phase4.sh --seed 460 --rounds 32 --steps 128
bash tests/phase5.sh
bash tests/phase6.sh
bash tests/phase7.sh
bash tests/phase8.sh
bash tests/phase9.sh
```

### 失败与复验

- 同时运行多套临时集群时，P5 空库核验遇到 PD 无响应，P6 主键提交故障后的独立写入超时返回 UNKNOWN，P8 差分遇到存储不可用。多个 PD 日志同期出现长时间未完成的请求。保留原超时和断言，换全新隔离环境逐套重跑 P5、P6、P8 通过。没有重放原集群中的 UNKNOWN 写入。
- 首次组合执行 P9 时修改了正在运行的脚本，导致后续命令被截断。固定脚本后，单独的 Cluster 测试和完整 P9 从头运行都通过。

### 未覆盖风险

- 本机回环环境不能覆盖真实多机分区、掉电和磁盘损坏。随机种子和有界并发历史不能穷尽所有时序。
- 仅支持同槽、DB 0、限定大小的一笔事务。SLOTSCAN 在并发写入下只承诺每页独立快照。游标校验用于发现误用，不能当作权限凭证。业务请求 ID 过期后仍须对账。
