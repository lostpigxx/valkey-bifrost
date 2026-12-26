# Phase 3 正确性设计与验收

以 `fa28a4d` 的四命令实现为基线。下文扩展 [原型协议](design.md) 和 [架构](architecture.md)。各项都沿用 DB 0、二进制键值、槽归属、分区版本和提交确认规则。写入超时、UNKNOWN、断连都可能已经提交。未经核实不能重放。

## P3.0 回归入口

`bash tests/correctness.sh` 是本地和 [CI](.github/workflows/correctness.yml) 的共同入口。需要稳定版 Rust、rustfmt、Clippy、C 编译器、Python 3.10+、Valkey 9.1.0、PD 和 TiKV 8.5.2。独立运行下文 Python 用例前按 [README](README.md) 构建并设置 BIFROST_MODULE。测试只启动临时回环实例，禁止向已有数据库注入故障。

| 检查 | 失败条件 |
| --- | --- |
| Rust 常规测试与两次 `--ignored` | 单 Region 和显式切分后都验证锁后当前读、过期锁预写拒绝、确认、交接和同键顺序 |
| module.py、cluster.py | RESP2/3、并发计数、断连、卸载、Valkey 重启、MOVED/ASK 或失权行为偏离协议 |
| consistency.py、regions.py | 固定种子 310 的 400 步四命令模型与两个缓存实例任一返回值不符，或 Region 切分后读写、批内错误隔离出错 |
| faults.py、recovery.py | 逐键递增序列有洞、读倒退、崩溃后确认值丢失、未确认写被重复应用，或 TiKV 不可用时读出缓存 |

本机 macOS ARM64（PD x86_64）通过格式、Clippy、22 项常规测试及两轮各 16 项 TiKV 测试。所有 Python 场景通过，含 18,240 次读与 5,760 次递增、96 条在途崩溃用例和 TiKV 重启。首次构建受本机 Cargo 镜像配置影响，改用预缓存依赖后通过。测试结束后本地日志包装器使用了 zsh 保留变量，已修正包装器，仓库入口使用 bash。已检查 CI YAML 和安装包地址，尚未在托管 runner 上运行。单机进程故障不涵盖机房隔离、磁盘损坏或多副本同时失效。

## P3.1 递增请求 ID 与结果查询

`BR.INCRBY key delta [ID deadline_ms:nonce]` 兼容旧格式。ID 只在同一 DB 0 二进制键内有效，跨连接、Valkey 重启和槽交接保留。截止时间使用正整数 Unix 毫秒，冒号后的随机串为 1～64 字节。两者共同组成 ID。锁齐后按 PD 时间要求 `now < deadline <= now + 86400000`，内存后端使用本机时间。客户端应预留时钟误差和处理时间。例如在 shell 中执行

```sh
id=$(python3 -c 'import time,uuid; print(str(time.time_ns()//1000000+3600000)+":"+uuid.uuid4().hex)')
valkey-cli -p 16379 BR.INCRBY '{demo}counter' 2 ID "$id"
valkey-cli -p 16379 BR.RESULT '{demo}counter' "$id"
```

首次成功绑定 delta 和结果。重复调用只返回第一次的整数，值已删除或变化也不重新计算。不同 delta 返回 IDCONFLICT。语法、整数和溢出错误不占用 ID。BR.RESULT 在授权快照中返回原整数或空回复。空回复仅代表此快照未见结果，仍可能在途。UNKNOWN 或断连后先查询，有效期内只能用完全相同的键、ID、delta 恢复请求。到期后写入和查询都返回 IDEXPIRED，须业务对账，换 ID 或修改截止时间会成为新请求。锁后判定通过的写入可能在截止时间之后才提交。无 ID 写入继续禁止盲目重放。

记录键为 `03 | slot:u16 | key_len:u16 | key | deadline_ms:u64 | nonce`，值为大端 `delta:i64 | result:i64`。带 ID 的递增独占本地队首，按分区、数据、必要的根、结果记录加悲观锁。新结果和数据、版本同事务写入，预写检查与提交确认沿用原路径。重复命中回滚只释放锁，不推进版本。查询绕过业务缓存。内存后端在进程退出时丢失结果。

验收通过。执行 `python3 tests/receipts.py`（内存与切分 TiKV）验证 16 路同 ID 竞争、参数冲突、空查询、时限、断连和 Valkey 重启。执行 `python3 tests/stack.py --split cargo test --locked receipt_recovers -- --ignored`，真实提交后测试钩子丢弃确认，得到 UNKNOWN；查询和交接后重复请求均返回 3，版本仍为 1。未模拟真实 RPC 丢包和超过一天的时钟漂移。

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
