# Phase 6 Set 与同槽集合事务

基线为 `676289c`。沿用 DB 0、BR. 前缀、二进制键、悲观事务、锁后当前读、PD 时间和提交确认。所有验收只在本机隔离的临时 Valkey 和 TiKV 上执行。运行独立 Python 脚本前按 README 设置 BIFROST_MODULE 和 PATH。故障注入产物仅用于测试。

## P6.0 提取集合对象布局与生命周期

[object.rs](../../src/storage/object.rs) 统一处理类型与头部的关联校验、对象代次、字段键、类型查询和整键期限。保留旧版 String 和 Hash 的编码。缺少头部、标记不符或代次超过分区版本时拒绝读取。

本机 `cargo test --locked` 28 项通过，`python3 tests/p5_hash.py` 双后端和 `python3 tests/p5_restore.py` 跨临时集群通过，包括旧槽根、二进制数据、16 行旧代回收和 12 份损坏输入。

## P6.1 Set 成员读写、计数与容量校验

新增 BR.SADD、BR.SREM、BR.SCARD 和 BR.SISMEMBER。标记为 `42 46 53 01`，04 头部在原 24 字节布局前加 S，05 键尾保存成员，物理值为空。标记与头部必须一致。每个成员最多 1024 字节，可为空。每集合最多 1024 个成员，每次增删最多 16 个参数。写入先锁分区、键、根、头部、旧代及可能新建的成员键，再取 PD 时间。空操作不推进版本，删除最后一个成员删除整键。

本机 Clippy、`python3 tests/p6_set.py` 和 `python3 tests/p5_hash.py` 通过。内存和切分 TiKV 均覆盖二进制、重复成员、12 路竞争、1024 个成员上限及超限后无部分变更。

## P6.2 成员枚举、批量查询与版本游标

BR.SMEMBERS 在 RESP2 返回数组，在 RESP3 返回集合。BR.SMISMEMBER 接受 1～16 个成员，按原序返回 0 或 1。BR.SSCAN key cursor [MATCH pattern] [COUNT n] 复用 HSCAN 的二进制匹配和版本校验。游标按原字符串回传，空页仍须检查游标是否为 0。每页独立取快照，遇到 STALECURSOR 从 0 重新扫描。分区内其他键写入也可能使游标失效。

本机 `python3 tests/p6_set.py` 和 `python3 tests/p5_hash.py` 双后端通过，覆盖协议切换、重复查询、空成员、分页、二进制模式、跨连接删除和同名重建。

## P6.3 同槽集合运算与快照读取

BR.SUNION、BR.SINTER、BR.SDIFF 接受 1～16 个同槽键。BR.SINTERCARD numkeys key ... [LIMIT n] 将实际键位置告知 Valkey，0 为不限制。单快照校验授权、整键期限和所有源对象的类型、计数、大小。按参数顺序计算差集，重复键不会在运算前丢失。只读并集最多包含 16 × 1024 个成员。

本机 `python3 tests/p6_set.py` 双后端通过，包括 COMMAND GETKEYS、跨槽拒绝、缺失与错误类型、重复键、自身相减、LIMIT 和 60 次双成员修改期间的并集快照。

## P6.4 同槽 SMOVE 原子转移与冲突隔离

BR.SMOVE source destination member 同时占位两个本地队列并锁定全部相关记录。源不存在返回 0，源存在则校验目标类型。源有成员时返回 1，目标已含成员时只修改源，源与目标相同则只查询。两键同分区时累积 revision 以确定新代次。已有集合保留各自 TTL，新目标永久有效。

本机 `python3 tests/p6_set.py` 双后端通过。12 路竞争只成功一次，48 次往返移动期间并集始终只有目标成员、交集始终为空。覆盖同分区碰撞、同键、满目标、错误类型和跨槽，拒绝转移后源成员仍存在。

## P6.5 原子覆盖集合运算结果与锁后复核

BR.SUNIONSTORE、BR.SINTERSTORE、BR.SDIFFSTORE 的首个键是目标，后接 1～16 个同槽源键。先锁全部分区、键、槽根和头部，再用锁后新快照定位源成员，逐批悲观当前读并校验安全点。每次补锁输出键后重取 PD 时间、重新求值，所有写键锁齐后才暂存。只替换目标代次，清除目标期限，空结果删除目标。目标可与任一源重叠。

本机 `python3 tests/p6_set.py` 通过，包括满容量 1024 个成员、超限原子拒绝、重叠源、类型错误、跨槽和并发读取。故障构建 `python3 tests/p6_lifecycle.py` 通过，确认事务开始后才加入的成员可见，锁住输出后排除集合到期时差集正确新增成员。

## P6.6 成员缓存、跨类型期限与旧代回收

SISMEMBER 在新快照校验授权、代次、版本、类型和 TTL 后复用缓存，可缓存成员缺失。其他集合运算直接读快照。TTL 和 DEL 作用到整键。过期回收在锁后核对类型、头部和期限。历史成员按共享的 fields_deleted 计数，清除历史行不会推进逻辑版本。

本机 `python3 tests/p6_set.py` 双后端与故障构建 `python3 tests/p6_lifecycle.py` 均通过。验证缓存命中、缺失变新增、迟到回填、NX/XX、KEEPTTL、PERSIST、MSET 和三种类型相互替换。过期候选产生后将 Set 重建为 Hash，同名字段、续期和版本均保留，旧代两条成员被清除，重复清理为 0。

## P6.7 SMOVE 幂等结果、授权交接与多类型备份恢复

BR.SMOVE source destination member [ID deadline_ms:nonce] 与 INCRBY、HINCRBY 共用源键 ID 空间。目标键和成员按长度及字节绑定，03 记录以 FFFF 区别于旧字段长度。0 和 1 都在原事务保存。首次只写结果时源分区版本推进一次，重复请求不推进。参数冲突返回 IDCONFLICT。期限最多 24 小时，UNKNOWN 或断连后先用 BR.RESULT source id 查询，空结果不能证明失败。仅在有效期内可用完全相同的原请求恢复，过期后须对账。其他 Set 写入没有 ID，不能盲目重放。

备份沿用 [01,06) 范围，含 Set 或 SMOVE 结果使用 BFRST003，兼容 BFRST001/002。校验标记与头部类型、代次、计数、成员空值和转移结果的目标槽。升级前停流、排空并备份，统一替换模块和工具。回退须恢复旧备份并核对后续写入，禁止混部。

本机 `python3 tests/p6_set.py`、`tests/receipts.py`、`tests/p5_hash.py` 双后端通过，含 12 路同 ID、零结果、删除后重试和跨命令冲突。故障构建 `python3 tests/p6_restore.py` 通过，覆盖旧备份升级、仅有转移记录、到期回收、旧进程及重启后拒绝访问、15 份重新计算 CRC 的损坏输入、跨集群导入丢失确认后的逐字节核验与续写。

### 分区版本耗尽回归

`python3 tests/p6_revision.py` 在独立 TiKV 导入最后一次可写的分区版本。首次 SMOVE 将 0 与版本上限一同提交，修复前 BR.RESULT 可读但原 ID 重试错误返回溢出。原因是预留可能用到的新代次早于结果查询。修复后只为可生成的代次取锁，直到确需修改时才拒绝版本溢出。Hash 同步处理，避免错误覆盖跨命令的 IDCONFLICT。原 ID 重试、跨命令冲突、空删除和拒绝实际新写入的测试均通过。

## P6.8 Set 原生差分、跨 Region 并发历史与故障恢复验收

统一入口为 [bash tests/phase6.sh](../../tests/phase6.sh)。与前期回归共用 Rust、Python 标准库、Valkey 9.1.0 和 PD/TiKV 8.5.2，先运行 release 构建，再构建独立的 fault 产物用于暂停、终止和丢弃确认。在仓库根目录按 README 运行，测试只使用临时回环数据库。本次未使用 GitHub Actions。

| 本机复现 | 结果 |
| --- | --- |
| `tests/p6_set.py`、`tests/p6_revision.py` | 内存与切分 TiKV 验证 15 条 Set 命令及原有跨类型行为，极限版本专项回归通过。用真实 valkey-cli 执行 README 示例，交集为 0，合并后恰好 3 个成员 |
| `tests/p6_diff.py` | 原生 Valkey 与 BR. 对照。两个后端各跑 RESP2、RESP3，种子 682、683 每组 500 步，合计 2000 步。22 种随机命令的响应和操作后相关键的类型、内容、期限状态均一致 |
| `tests/p6_history.py` | 种子 688，两个进程四个客户端。显式切分授权与业务数据，再将 A、B 的成员记录分到不同 Region。64 组共 1024 个事件都能找到满足实时顺序的串行解释。检查器拒绝丢失成员、重复成员和重复 ID 返回改变三个反例 |
| `tests/p6_lifecycle.py`、`tests/p6_restore.py` | 在锁等待、TTL、清理、缓存、交接与导入确认丢失处实测。旧备份可升级，新备份再次导出字节一致，全部 15 份损坏文件被拒绝 |
| `tests/p6_faults.py` | 单 Region 一阶段提交后崩溃，加上跨 Region 锁后、暂存后、预写后、确认丢失、主键提交后和部分次级提交后的 SMOVE 与 SUNIONSTORE，共 13 例。核对两边成员、计数、TTL、缓存、revision 和原 ID 结果均通过 |
| `tests/p6_faults.py` 三投票副本 | 在 Commit RPC 途中暂停多数副本或终止 Leader。两次都返回 UNKNOWN。前者恢复后查到结果 1，成员已移动。后者查不到结果，成员仍在源集合。没有根据空结果重发写入，也不要求每次故障的提交结局相同 |
| `bash tests/correctness.sh` 与 `python3 tests/leader.py` | 格式、Clippy、28 项常规测试及单 Region、切分 Region 各 21 项集成测试通过。临时 Valkey Cluster 验证动态路由、跨槽拒绝、交接后旧缓存拒绝服务与新节点读写。原有重启、恢复及三副本选主通过 |
| `bash tests/phase4.sh --seed 460 --rounds 32 --steps 128` 与 `bash tests/phase5.sh` | 故障、恢复、4096 步随机组合、Hash 差分与并发历史等回归均通过 |

### 失败与复验

同时运行四套本地回归时，曾有一次锁后崩溃用例在核对原值、计数、期限、版本和结果后，新增成员的 SADD 没有返回预期的 1。原断言未记录回复，无法确认原因。已增加实际回复、超时、未确认提交计数和只读成员状态的失败诊断。没有修改超时、放宽断言或重发未决写。之后完整 P6 通过，另在三套新建数据库中顺序复跑 13 个提交边界场景，合计 39 例均通过。保留该次未能稳定复现的失败记录。

单独复现提交边界时，设置 BIFROST_MODULE 指向 fault 构建并使用同目录的 bifrost-ctl，在仓库根目录执行以下命令。

```sh
PYTHONPATH=tests python3 - <<'PY'
from p4_commit import check
from p6_faults import prepare
from stack import tikv
for _ in range(3):
    with tikv() as pd:
        check(pd, prepare, "p6")
PY
```

### 范围与风险

差分按成员集合对比，不依赖集合枚举顺序，正 TTL 只对比生效状态，绝对期限与失效边界由恢复和受控暂停另测。并发检查限固定种子、有限历史和本机临时进程。未覆盖真实多机网络分区、物理磁盘损坏、所有并发调度与超大对象。当前只有整键 TTL，不支持跨槽运算、随机取出或在线迁槽。
