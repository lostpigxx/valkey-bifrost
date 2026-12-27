# P24.8 动态订阅写入中断与恢复验收

使用与 [P24](phase24.md) 相同的本地编译环境，以下命令只创建临时目录和回环端口。需要 Python 3.10+、Valkey、PD、TiKV 和 Rust。故障构建只能加载到隔离的测试进程。

```sh
set -eu
unset BIFROST_TEST_PD BIFROST_TEST_DIR BIFROST_TEST_GATE PYTHONOPTIMIZE
case "$(uname -s)" in
    Darwin) ext=dylib ;;
    Linux) ext=so ;;
    *) exit 2 ;;
esac
target="${CARGO_TARGET_DIR:-$PWD/target}"
cargo build --locked --release
BIFROST_MODULE="$target/release/libbifrost.$ext" python3 tests/p24_crash.py
cargo build --locked --profile fault --features fault-injection
BIFROST_MODULE="$target/fault/libbifrost.$ext" python3 tests/p24_faults.py
```

## 断点选择

测试使用独立的生产者、订阅者 A 和订阅者 B。每条流均有两个 P20 保护队列和独立的 SQLite 客户端日志与控制库。业务入账在 Valkey 内存或 TiKV 实现的收件箱，SQLite 仅记录控制历史和原请求。测试夹具先构造真实业务状态，再在写入已登记、尚未发帧的位置暂停。校验命令首键、键集、操作、宽度、DS18 和两处原请求 ID，防止误把其他准备操作认作断点。

| 断点 | APPLYV 键数 | 故障前状态和判据 |
| --- | ---: | --- |
| activate | 9 | P21 旧事件已有 B 的回执。激活后事件属于 v1，旧成员表值不变且版本更新，旧入口拒绝 |
| join | 7 | v1 只有 A。B 登记成功也仍处于 joining，不获得旧事件 |
| add | 8 | B 已登记。只有生产者版本切换成功才进入 v2，后续新事件才包含 B |
| publish | 12 | v1 已发旧事件，v2 同一事务发两个二进制事件。原始 B24 凭据中的 40 字节标识须与受检查的版本头相同 |
| remove | 8 | 旧事件的 B 已入账。移除 A 只影响后续发布，旧事件仍须 A 与 B |
| exit | 8 | A 已移除并完成旧事件。只有退出记录提交才从 draining 变成 exited。只提供 B 的历史汇总被拒绝 |
| summary | 3 | A 已退出。旧事件仍按原 A、B 名单提交汇总回执，故障后为 pending 或 confirmable |
| final | 6 | 旧事件已有完整汇总回执。最终确认前为 confirmable，提交后为 delivered |

[客户端中断](tests/p24_crash.py) 在私有目录写下待检查帧，主进程只用它读取提交前快照和定位回执。客户端在发帧前或取得成功回复但尚未更新本地日志时被强制终止。重新打开全部日志，只读检查前后状态。应用日志不保存可重放的操作序列。单独检查内存端可在脚本命令后加 `--memory`。

[TiKV 提交故障](tests/p24_faults.py) 每例分配六个互异槽，与此前所有断点隔离。客户端发送前捕获原帧，测试 Valkey 只发送这一次。先做单 Region 的 `one_pc`，再切分元数据和业务数据。提交前断点为 `locked`、`staged`、`prewritten`，提交后断点为 `lost_ack`、`primary`、`partial`。最后一个提交前断点后至少等待 21 秒再统一核对这些遗留锁。等待本身不证明回滚。另起三副本集群验证暂停多数副本时的加入切换，以及终止主锁所在 Region 的 Leader 时的退出。

## 查证与诊断

每例打印断点名、阶段和原请求 ID。核对 BR.RESULT WITHSTATUS、所有键的值和版本、已预热与新读端、控制历史与订阅者积分。无回执且完整状态未变时仍保持 pending。测试仅在原写入进程已隔离、仍使用原始独占存储并检查完整控制历史后，显式冻结并批准换代。旧请求在客户端保留未决。遇到 COMMITTED 时核对全部版本，再按原请求 ID 补本地确认。新任务使用不同业务 ID，绝不靠重发原帧判断是否提交。

发现意外 UNKNOWN 时原样报告异常，尝试只读查询该请求，并输出观察节点的锁冲突、死锁、回滚和未确认提交等计数。这些计数只供排查，无法证明某次具体 RPC 的结局。

## 本地结果

- `python3 tests/p24_crash.py` 通过。临时内存和切分 TiKV 各 16 次客户端强杀。逐项核对 32 个独立原始 ID，16 次提交前中断查到 MISSING，16 次收到回复但未落本地日志时中断查到 COMMITTED。控制记录尚未结算时，受影响的生产者禁止重新打开动态流。若未决的是新订阅端，查询它的状态会被拒绝，生产者仍能读取旧事件的原名单。对无证据的请求尝试直接结算时被拒，控制历史未变。隔离换代并发出不同业务 ID 的新任务后，旧请求仍留在客户端未决列表。
- 临时单副本 TiKV 验证 56 个提交断点，覆盖 336 个互异槽，全部通过。32 次查到 COMMITTED，包括 8 次故意丢失提交确认后返回 UNKNOWN。24 次查到 MISSING，原始值与版本保持不变且控制历史未决。逐个校验后用 `bifrost-ctl check` 复核受影响流的两个槽。
- `python3 tests/p24_faults.py` 的两个三副本场景均通过。本轮停止多数副本时，加入切换返回 UNKNOWN，查到 COMMITTED，生产者版本为 v2，B 状态为 active，旧事件仍只归 A。退出时终止主锁所在 Region 的 Leader，返回 UNKNOWN，选举后查到 MISSING，仍为 draining 且控制历史未决。完成隔离换代后，用原始 A、B 集合汇总历史事件成功。后续复现允许任一时序产生的合法提交结果，成功回复必须匹配实际提交。

首次分项执行的 32 个客户端中断、56 个提交断点、2 个三副本场景未出现非预期失败。三副本故障在单机进程层复现，未覆盖异地故障、整组持久卷回退或退出与另一台机器上的独立管理操作同时发生的情形。测试保留完整控制历史，使用单独的 SQLite 控制库，不覆盖共享控制库本身失联的组合故障。

## 合并回归的断点超时与切分对照

首次合并回归在 `one_pc / final` 等待标记 15 秒后超时。日志有准备好的原请求 ID 和观察节点的累计计数，缺少当时的 Region 边界、写端回复和原请求回执。临时集群已销毁，无法确定这笔请求的结局和超时的唯一原因。没有补发请求，也没有把这轮算作通过。

客户端只有在实际走 1PC 时才到达该断点。故障矩阵现在用 [本地集群夹具](tests/stack.py) 的 `fixed_layout=True` 暂缓按负载自动切分，逐次检查 01～08 前缀之间没有切分点，仍要求 8 次都实际到达 1PC 标记。随后为另一个最终确认准备全新请求，在准备和发送之间显式切分 02。预先放行测试断点，若经过 1PC 仍会留下标记。检查这一帧只发送一次，写端有一次 2PC、零次 1PC、没有标记，独立读端查到原 ID 已提交，逐键版本和历史汇总正确。后续 48 项仍用切分集群核对原有断点。其他模型和恢复测试允许自动切分。

[超时诊断](tests/p24_diagnostics.py) 补测没有 SDK 票据的异常。故障矩阵在注入前提供原始首键和 ID，异常时只读查询 `BR.RESULT WITHSTATUS`，并保留原始异常。使用新集群重跑 `bash tests/regression.sh 24` 通过。56 个断点加一项切分对照覆盖 342 个互异槽。加上客户端中断和三副本故障，91 个不同 ID 分别核对准备、回执、最终判断。50 个查到 COMMITTED，41 个查到 MISSING 并按未决处理。
