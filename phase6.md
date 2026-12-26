# Phase 6 Set 与同槽集合事务

基线为 `676289c`。沿用 DB 0、BR. 前缀、二进制键、悲观事务、锁后当前读、PD 时间和提交确认。所有验收只在本机隔离的临时 Valkey 和 TiKV 上执行。运行独立 Python 脚本前按 README 设置 BIFROST_MODULE 和 PATH。故障注入产物仅用于测试。

## P6.0 提取集合对象布局与生命周期

[object.rs](src/storage/object.rs) 统一处理类型与头部的关联校验、对象代次、字段键、类型查询和整键期限。保留旧版 String 和 Hash 的编码。缺少头部、标记不符或代次超过分区版本时拒绝读取。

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
