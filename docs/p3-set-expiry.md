# V1-P3.5 第二轮　标准 SET 能否同时写入值和期限

**可以。** 独立入口现在接受 `SET key value EX seconds` 和 `SET key value PX milliseconds`。在本机单副本 TiKV 上，单 Region 和双 Region 的覆盖写均只提交一笔事务。五个中断场景中，旧值和旧期限一起保留，或新值和新期限一起生效。替换进程后，两个键都按原期限到期。

**一次写入的原子性无法防止客户端重复执行。** 在原生 Valkey 9.1.0 和 Bifrost 上，丢弃一条成功回复后，redis-py 7.1.0 默认重发了同一条 `SET PX`，使期限后移。应用若要求固定截止时间或写入只生效一次，不能只依赖这两个相对期限选项。

## 改动和对照

[首轮](p3-value.md)观察到，普通 `SET` 覆盖后会清除原期限。若此时发送方停止，后续的 `EXPIRE` 根本不会执行。第二轮只修改[标准请求解析](../src/protocol.rs)，把一组期限参数转换成带 `Expiry::After` 的 `Operation::Set`。复用原有的加锁、[计算绝对期限](../src/storage/string.rs)和[写事务](../src/storage.rs)。[数据记录](../src/record.rs)把 8 字节到期时间与值一起编码，版本水位随同一事务更新。未增加存储格式或额外的设置期限请求。

| [标准客户端对照](../tests/v1_p3_set_expiry.py) | 本轮观察 |
| --- | --- |
| redis-cli 7.2.11、redis-py 7.1.0，RESP2 和 RESP3 | 两端均通过大小写混合、新建、覆盖、空值、二进制值、秒和毫秒换算检查。无选项覆盖后 `PTTL = -1` |
| 两端共同拒绝的 23 组输入 | 包括参数缺失、混用 EX/PX、非正数、前导零、加号、小数、空串、内含零字节、整数越界、秒转毫秒溢出及加上当前时间后溢出。两端都接受 `PX 4611686018427387904` |
| 独立入口额外拒绝的 8 组输入 | 同类选项重复、与 NX 或 XX 组合、KEEPTTL、EXAT、PXAT、GET。单独核对原生 Valkey 时，重复 EX 或重复 PX 可成功，原型只接受一组 |

每次拒绝均检查 `-ERR`、旧值和原到期时间。独立入口的 31 组输入另经模块 `BR.GETV` 核对版本未变。用单调时钟在每次 `PTTL` 前后取样，估算到期区间，允许 150 ms 偏差。错误文本未逐字比较。标准入口检查有符号 64 位持续毫秒数和最终到期时间，模块 `BR.SET EX` 保留原有的无符号毫秒上限。

## 提交中断后能读到什么

使用单副本 TiKV，先在一个 Region 上验证，再切分为两个 Region。预先写入以建立授权条带。对 EX、PX 各观察一次正常覆盖，每次均记录一次事务开始、一次预写调用、一次确认提交，未重试加锁。单区收到一份预写响应并采用 1PC，双区收到两份并采用 2PC。

另用五个键分别预置 `old` 和 300 秒期限，独立进程尝试写入 `new` 和 60 秒期限。通过[存储层](../src/storage.rs)和 [SDK](../vendor/tikv-client/src/transaction/transaction.rs) 的故障注入点中断写进程，不重发命令。等待 21 秒让遗留锁过期，通过另一进程的模块读取值、版本与剩余期限。

| 中断位置 | 参数 | 回读值和版本 | 剩余毫秒 |
| --- | --- | --- | ---: |
| `staged`，写入已暂存，尚未提交 | EX | old，原版本 | 278249 |
| `prewritten`，2PC 预写后、主键提交前 | PX | old，原版本 | 278600 |
| `one_pc`，1PC 已提交，尚未回复 | PX | new，新版本 | 38449 |
| `primary`，2PC 主键已提交，尚未发起次键提交 | EX | new，新版本 | 38800 |
| `lost_ack`，屏蔽成功的主键提交回复，收到 `-UNKNOWN` 后终止进程 | PX | new，新版本 | 38900 |

最后一例计数为一次提交调用、一次未确认。该例特意在提交成功后屏蔽确认，不能由此推断所有 `-UNKNOWN` 均已提交。以上只覆盖列出的进程和消息中断点，未模拟多副本故障或并发接管。

## 进程替换与客户端重发

- [替换计算进程](../tests/v1_p3_replacement.py)时先停旧进程，再用新地址和空工作目录连接原 PD 和 TiKV。独立入口的 `EX 4` 剩余毫秒从 3950 降至 3498，`PX 4500` 从 4450 降至 3949。原生 Valkey 复用 AOF 目录也通过。两端均核对到期区间，等到键实际过期后确认 `PTTL = -2`、`GET` 缺失。分步写中断仍留下无期限新值。
- [代理](../tests/v1_p2.py)收到首个 `SET … PX 60000` 的 `+OK` 后，先从另一个连接读取剩余期限，等待 400 ms，再断开连接并丢弃回复。默认重试时两端均观察到两次成功写入，客户端收到成功，第二次到期区间明显后移。关闭重试时两端均只观察到一次成功写入，期限无明显变化，调用方收到连接错误。等待时间用于区分两次写入，不能用来估计性能。

**决定。** 保留标准入口的单组 EX/PX 支持。先确认目标应用能否接受重试造成的延期和覆盖，能否处理结果未知。若不允许延期，可再评估绝对期限，但它本身不能阻止重发覆盖其他写入。尚无证据证明整体采用成本低于现有持久化方案。

## 复现

2026-12-30，基线 `deea2d3`，包含代码和脚本的测试树 `ec922967f15275149bc7936cd6b3add4c17449e5`，不含本轮文档。macOS arm64，Rust 1.100.1、Python 3.14.6、Valkey 9.1.0、PD 和 TiKV 8.5.2。准备 [P1 工具链](p1-entry.md#复现与撤回)、redis-cli 7.2.11，在独立 Python 环境安装 `redis==7.1.0`。脚本自建临时实例。按下列顺序执行，故障注入和计数仅用于最后一组。

```sh
set -e
unset BIFROST_MODULE BIFROST_TEST_PD BIFROST_TEST_GATE BIFROST_TEST_DIR BIFROST_TEST_PORT
unset CARGO_TARGET_DIR PYTHONOPTIMIZE REDISCLI_AUTH VALKEYCLI_AUTH
cargo build --locked --features resp-prototype --lib --bin bifrost-resp --bin bifrost-ctl
python3 -u tests/v1_p1.py
python3 -u tests/v1_p2.py
python3 -u tests/v1_p3_set_expiry.py
python3 -u tests/v1_p3_replacement.py
cargo build --locked --features bench-metrics,fault-injection --lib --bin bifrost-resp --bin bifrost-ctl
python3 -u tests/v1_p3_set_expiry.py --fault
```

格式检查、Python 编译检查、默认与全特性 Clippy 均通过。`cargo test --locked` 在默认、`resp-prototype` 和全部特性三种配置下分别通过 34、38、38 项，分别忽略 27、27、31 项。未跑压测或 17 组全量存储回归。本机同级目录 `../bifrost-v1-p3.5-set-expiry-deea2d3/` 保存基线、补丁与日志，主要结果见 `logs/normal.log`、`logs/fault.log`、`logs/entry.log`。
