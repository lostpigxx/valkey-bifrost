# Phase 3 正确性设计与验收

以 `fa28a4d` 的四命令实现为基线。下文扩展 [原型协议](../../design.md) 和 [架构](../../architecture.md)。各项都沿用 DB 0、二进制键值、槽归属、分区版本和提交确认规则。写入超时、UNKNOWN、断连都可能已经提交。未经核实不能重放。

## P3.0 回归入口

`bash tests/correctness.sh` 是本地回归入口。[历史 CI 配置](../../.github/workflows/correctness.yml) 已停用。需要稳定版 Rust、rustfmt、Clippy、C 编译器、Python 3.10+、Valkey 9.1.0、PD 和 TiKV 8.5.2。独立运行下文 Python 用例前按 [README](../../README.md) 构建并设置 BIFROST_MODULE。测试只启动临时回环实例，禁止向已有数据库注入故障。

| 检查 | 核对内容 |
| --- | --- |
| Rust 常规测试与两次 `--ignored` | 单 Region 和显式切分后都验证锁后当前读、过期锁预写拒绝、确认、交接和同键顺序 |
| module.py、cluster.py | RESP2/3、并发计数、断连、卸载、Valkey 重启、MOVED/ASK 或失权行为偏离协议 |
| consistency.py、regions.py | 固定种子 310 的 400 步四命令模型与两个缓存实例任一返回值不符，或 Region 切分后读写、批内错误隔离出错 |
| faults.py、recovery.py | 逐键递增序列有洞、读倒退、崩溃后确认值丢失、未确认写被重复应用，或 TiKV 不可用时读出缓存 |

P3.0 建立基线时，本机 macOS ARM64（PD x86_64）通过格式、Clippy、22 项常规测试及两轮各 16 项 TiKV 测试。所有 Python 场景通过，含 18,240 次读与 5,760 次递增、96 条已接收请求的崩溃用例和 TiKV 重启。首次构建受本机 Cargo 镜像配置影响，改用预缓存依赖后通过。测试结束后本地日志包装器使用了 zsh 保留变量，已修正包装器，仓库入口使用 bash。托管环境的运行情况见下节。单机进程故障不涵盖机房隔离、磁盘损坏或多副本同时失效。

### 历史 GitHub Actions 环境

[首次托管运行](https://github.com/lostpigxx/valkey-bifrost/actions/runs/51882707368)在启动 TiKV 8.5.2 时失败。Ubuntu runner 的文件描述符上限为 65,536，默认配置要求至少 123,880。[临时实例配置](../../tests/tikv.toml)将 RocksDB 与 RaftDB 的 max-open-files 各设为 8,192，单副本、重启和三副本测试共用，保留事务、持久化和副本数设置。可在单独的 Bash 子进程内用 `ulimit -n 65536` 复现该资源限制。最新结果见 [main 分支运行记录](https://github.com/lostpigxx/valkey-bifrost/actions/workflows/correctness.yml?query=branch%3Amain)。

[第二次托管运行](https://github.com/lostpigxx/valkey-bifrost/actions/runs/51883441893)已通过两轮 TiKV 测试，随后在 Valkey 崩溃后新写入的断言处失败。本机重复复现取得 UNKNOWN，超时 1 次，已完成的锁调用和提交调用均为 0。快照能看到已确认值时，崩溃进程的悲观锁仍可能有效。[崩溃测试](../../tests/faults.py)在重启后立即核对已确认值，只允许暂时性读错误重试。从旧进程退出计时，经过 SDK 的 20 秒锁期限和 1 秒余量后，再检查全部 96 个键并逐键发送一次新递增。保留默认请求时限和原有计数断言，不重发任何结果未知的写入。

[第三次托管运行](https://github.com/lostpigxx/valkey-bifrost/actions/runs/51884431010)中，首键写入成功，但第二个键仍报 `TxnNotFound`。跨 Region 的悲观主锁过期并被替换后，另一个 Region 可能仍有次级锁。执行 `python3 tests/stack.py --split cargo test --locked --test locked orphan -- --ignored`，修复前在新事务锁次级键时复现，修复后两笔新写均提交并读回。客户端在 CheckTxnStatus 阶段识别分片层与错误提取层的两种包装，仅在唯一错误精确匹配事务开始时间及主键时进入原有期限检查。到期后仍向 TiKV 复查，复查失败则返回错误。未改变业务重试、预写检查或提交确认。

## P3.1 递增请求 ID 与结果查询

`BR.INCRBY key delta [ID deadline_ms:nonce]` 兼容旧格式。ID 只在同一 DB 0 二进制键内有效，跨连接、Valkey 重启和槽交接保留。截止时间使用正整数 Unix 毫秒，冒号后的随机串为 1～64 字节。两者共同组成 ID。锁齐后按 PD 时间要求 `now < deadline <= now + 86400000`，内存后端使用本机时间。客户端应预留时钟误差和处理时间。例如在 shell 中执行

```sh
id=$(python3 -c 'import time,uuid; print(str(time.time_ns()//1000000+3600000)+":"+uuid.uuid4().hex)')
valkey-cli -p 16379 BR.INCRBY '{demo}counter' 2 ID "$id"
valkey-cli -p 16379 BR.RESULT '{demo}counter' "$id"
```

首次成功绑定 delta 和结果。重复调用只返回第一次的整数，值已删除或变化也不重新计算。不同 delta 返回 IDCONFLICT。语法、整数和溢出错误不占用 ID。BR.RESULT 在授权快照中返回原整数或空回复。空回复仅代表此快照未见结果，仍可能在途。UNKNOWN 或断连后先查询，有效期内只能用完全相同的键、ID、delta 恢复请求。到期后写入和查询都返回 IDEXPIRED，须业务对账，换 ID 或修改截止时间会成为新请求。锁后判定通过的写入可能在截止时间之后才提交。无 ID 写入继续禁止盲目重放。

记录键为 `03 | slot:u16 | key_len:u16 | key | deadline_ms:u64 | nonce`，值为大端 `delta:i64 | result:i64`。带 ID 的递增独占本地队首，按分区、数据、必要的根、结果记录加悲观锁。新结果和数据、版本同事务写入，预写检查与提交确认沿用原路径。重复命中回滚只释放锁，不推进版本。查询绕过业务缓存。内存后端在进程退出时丢失结果。

验收通过。执行 `python3 tests/receipts.py`（内存与切分 TiKV）验证 16 路同 ID 竞争、参数冲突、空查询、时限、断连和 Valkey 重启。执行 `python3 tests/stack.py --split cargo test --locked receipt_recovers -- --ignored`，真实提交后测试钩子丢弃确认，得到 UNKNOWN。查询和交接后重复请求均返回 3，版本仍为 1。未模拟真实 RPC 丢包和超过一天的时钟漂移。

## P3.2 到期与按槽回收

数据到期时间为 0 表示永久，`now >= expires` 时逻辑不可见。物理回收由运维方按需或定期调用。例如清理 1/1 持有的 903 槽

```sh
target/release/bifrost-ctl 127.0.0.1:2379 903 sweep 1 1
```

工具用同一个 PD 快照分页扫描 02、03 两个前缀，每页最多 8 条。逐条对过期候选的分区与目标做悲观当前读，必要时锁根，校验 owner/epoch、原始字节完全相同及锁后 PD 时间。续期、覆盖、已删除均跳过。清除数据和推进分区版本原子提交，过期结果记录独立删除，无须改变业务缓存版本。每条单独确认，输出 data_deleted 和 receipts_deleted。中止、超时或失权时可能部分完成，先检查授权和现状，下一次扫描重新判定。没有后台常驻线程，未运行清理的槽会持续占用存储，内存后端只做逻辑过期。

验收通过。`python3 tests/sweep.py` 切分 Region，20 个相互前缀重叠的键中删除 18 个和 1 个过期结果，续期值、永久空值及未过期结果都在，第二遍删除 0 条。过期 ID 仍拒绝重发。`python3 tests/stack.py --split cargo test --locked stale_cleanup -- --ignored` 验证清理等锁期间发生覆盖，锁释放后保留新值及其版本，交接后拒绝旧进程清理。相等边界见 `cargo test --locked layout_and_deadlines`。未模拟长扫描跨 TiKV GC 安全点或进程恰在清理提交时崩溃。

## P3.3 单键 String

所有键值保持二进制安全。布尔结果为 0 或 1，空回复与零长度值分开。每个参数独立传给 valkey-cli 或 RESP。旧的 GET、SET、DEL、INCRBY 接口继续可用。

| 命令 | 规则 |
| --- | --- |
| `BR.EXISTS k` | 当前快照存在且未过期返回 1 |
| `BR.SET k v [NX或XX] [EX 秒或PX 毫秒或KEEPTTL]` | 条件和期限的顺序可换，条件和期限各只能出现一次。NX 仅缺失时成功，XX 仅存在时成功。成功返回 OK，条件不满足返回空。KEEPTTL 只继承有效键的期限，默认清除旧期限 |
| `BR.TTL k`、`BR.PTTL k` | 缺失或过期返回 -2，永久返回 -1。剩余时间分别按最近整秒（500 ms 向上）和毫秒返回 |
| `BR.EXPIRE k 秒`、`BR.PEXPIRE k 毫秒` | 有效键改期限返回 1，非正数立即删除，缺失返回 0 |
| `BR.PERSIST k` | 仅移除有效期限时返回 1 |
| `BR.INCR k`、`BR.DECR k` | 等价于无 ID 的 INCRBY 1 或 -1，沿用整数边界和 TTL |
| `BR.GETDEL k` | 原子返回并删除有效值，缺失返回空 |
| `BR.GETEX k [EX 秒或PX 毫秒或EXAT 秒或PXAT 毫秒或PERSIST]` | 返回原有效值，不带选项时仅读取。带选项时设置相对期限、Unix 绝对期限或移除期限，已过去的绝对期限立即删除。缺失返回空 |

SET 与 GETEX 的期限参数必须为正整数。新期限按有符号 64 位毫秒检查溢出，保留旧 SET EX 的无符号存储范围，极长旧期限的 PTTL 若无法表示会报溢出。只读元信息与数据在同一授权快照判断。条件写、取后改和过期操作均在锁齐后判定，不进入独立键合批。条件失败、缺失时的 GETDEL、没有期限的 PERSIST 等无变更分支回滚释放锁，不创建分区、不推进版本。旧 DEL 仍可物理清除已过期项。

验收通过。`cargo test --locked` 覆盖秒取整、恰好到期、旧 EX 范围与条件失败不推进版本。`python3 tests/strings.py` 在内存和切分 TiKV 上验证 RESP2/3、二进制值、冲突选项、期限继承和溢出，12 路 NX、GETDEL 各有且仅有一个成功者。首次合跑跨 Region Rust 测试有 3 项失败，P3.1 和 P3.2 用了原最大批次测试的槽 1301/1302。改为独立槽 3101/3201 后 `python3 tests/stack.py --split cargo test --locked -- --ignored` 的 18 项全部通过，结果查询和双缓存模型也通过。未覆盖所有命令组合的并发历史，EXPIRE/PEXPIRE 仅实现基本形式。

## P3.4 同槽 MGET 与 MSET

```sh
valkey-cli -p 16379 BR.MSET '{demo}a' 1 '{demo}b' 2 '{demo}a' 3
valkey-cli -p 16379 BR.MGET '{demo}a' '{demo}b' '{demo}missing' '{demo}a'
```

MSET 返回 OK，最后一对覆盖同名键，清除旧期限。MGET 按请求顺序返回数组，例中为 3、2、空回复、3。每条允许 1～16 个键（重复也计入），每键 4 KiB，每值 1 MiB，MSET 所有输入值合计至多 4 MiB。Valkey 注册全部路由键，模块也按 CRC16/XMODEM 与首对非空内容的花括号规则复核每个槽。首对括号为空时使用整个键。即使单机运行也会拒绝 CROSSSLOT。

MGET 在一个 PD 时间戳内读取根、分区与数据，按同一时刻判断所有 TTL，绕过单值缓存。MSET 按本地队列编号升序一次登记所有位置，再等待各自队首，取消会释放全部位置。去重后依次悲观锁定有序分区、业务键和根。每一项都检查授权、记录编码和版本溢出，每个不同键推进所在分区版本一次。全部检查成功后一次暂存并提交，任何成员出错都不能拆批。UNKNOWN 或断连后禁止自动重放。

验收通过。`python3 tests/multi.py` 在内存和跨 Region TiKV 上检查重复键、二进制、空值、过期、同分区、跨槽、长度和参数错误。反向键序的 160 笔写与 160 次读没有混合版本。丢弃回包后只读核对两个值。`python3 tests/stack.py --split cargo test --locked multi_ -- --ignored` 验证阻塞时后续单键写不能越位、损坏旧值使整笔失败且版本不变、交接拒绝。`python3 tests/stack.py python3 tests/cluster.py` 验证三主节点路由和交接。未覆盖跨槽事务或在线槽迁移中途切换。

## P3.5 快照、离线恢复与核验

面向专用 TiKV TxnKV 命名空间。下文为 Phase 3 格式。[Phase 5](phase5.md) 将范围扩展为 `[01,06)` 并为 Hash 和对应结果增加 BFRST002 格式。Phase 3 导出在一个 PD 快照中分页读取 `[01,04)`，覆盖所有槽的根、分区、数据和请求结果。保留空值、二进制、绝对毫秒期限、已过期但尚未清理的记录和旧格式根。导出后产生的提交不在文件中。需要完整切换时先停流，排空写入，暂停交接和清理，保留源库用于核对。下面的 SOURCE_PD 与 EMPTY_PD 必须是分开的集群。

```sh
ctl=target/release/bifrost-ctl
"$ctl" export "$SOURCE_PD" backup.bfr
"$ctl" verify backup.bfr
"$ctl" verify "$SOURCE_PD" backup.bfr
"$ctl" import "$EMPTY_PD" backup.bfr
"$ctl" verify "$EMPTY_PD" backup.bfr
"$ctl" "$EMPTY_PD" 903
```

- 文件头为 `BFRST001` 和大端 u32 记录数。随后每条是两个大端 u32 长度、键、值。末尾大端 CRC32 覆盖此前所有字节。导出使用新文件，权限 0600，拒绝覆盖已有路径。失败时丢弃不完整文件。CRC32 用于发现意外损坏，不提供防篡改或加密，只接受可信来源的文件。
- 文件校验拒绝超限、截断、尾随字节、重复或无序键、错误槽号、损坏值、孤立分区、授权不一致和非法版本。旧格式数据可以继承非零根版本，结果记录必须存在对应分区。带 PD 的 verify 还用新快照逐条比对原始字节。比对前先停止目标的写入和清理。
- 仅恢复到**离线且为空**的目标。完整校验在建连前完成。用槽 0 根的悲观锁串行化导入，检查命名空间为空，分批锁定全部目标键并当前读，再一次暂存、预写和提交。空文件只核验空库。维护锁无法拦截其他槽的独立业务写，必须停掉目标侧所有服务和管理任务。导入超时或 UNKNOWN 先 verify，再核对事务结果，禁止直接重放。
- 恢复后用文件中的 owner/epoch 启动全新的模块进程，重新核对路由和结果，避免复用旧缓存。期限继续流逝。原生 Valkey Keyspace、集群路由、内存缓存及未完成请求均不在文件里。旧备份缺少快照之后的结果记录，不能据此重发未决写。
- 本版文件最多 64 MiB、65,536 条物理记录，整份校验后以一笔事务恢复，维护命令设 300 秒期限。超限会失败，不会截断为部分成功。不支持增量恢复、在线合并或跨集群时钟校正。

验收通过。`python3 tests/restore.py` 在两套临时切分 TiKV 间恢复。导出 147 条物理记录后关闭并清理源库。8 份损坏文件（截断、追加、位翻转、重算校验码后的错误文件头、超长字段、尾随内容、错误授权、重复键）均被 verify 和 import 拒绝，目标保持为空。正确文件导入后重导出完全相同，槽 903 保留 7/2 和版本 76。1 MiB 二进制值、空值、已过期与仍有效期限、失权、幂等查询和后续递增均符合预期。拒绝覆盖文件、非空目标及内容有变化的比对。未注入导入提交阶段断电、跨集群时钟大幅偏移或模拟接近文件上限的恢复。

## 整体验收记录

Phase 4 补充了维护快照的 PD GC 安全点检查。导出、在线比对、导入前的空库检查和清理都可能返回 `ERR snapshot expired at PD GC safe point`。停止相关并发维护后，用新快照核对数据库。清理中已经提交的各页不会自动回滚。详见 [Phase 4 验收](phase4.md)。

在本机 macOS ARM64、Valkey 9.1.0、PD/TiKV 8.5.2 和 Rust 1.100.1 上执行 `bash tests/correctness.sh`。P3.0～P3.5 全套通过，退出码 0。格式与 Clippy 通过，26 项常规 Rust 测试、单 Region 20 项、切分后相同 20 项均无失败。Python 覆盖模块生命周期、三主节点、模型、跨区、崩溃恢复和上述专项。最后一次崩溃测试中 96 条请求已被接收，进程被终止前读到 95 条在途，重启后看到 1 条生效，各键均在允许集合内。验收不假定未确认写必然失败。

### 三副本 Leader 故障

在主套件后独立运行 `python3 tests/leader.py`，需要同时启动 3 个 TiKV 投票副本和 2 个 Valkey 实例。测试确认切分后的两个 Region 都有 3 个投票副本，再丢弃一条带 ID 的递增回包，终止业务 Region 的 Leader 并等待重新选举。本机通过，剩余 2 个投票副本保留已确认的 50 次递增，交替续写到 100。另一组键查询得到 42，原 ID 重试仍为 42，缓存读取、TTL、二进制值和后续 MSET 均符合预期。此次故障发生在请求排空之后，未验证提交 RPC 途中失去多数副本或多机网络分区。
