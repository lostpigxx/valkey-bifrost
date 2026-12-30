# V1-P2　普通客户端能否直接访问 TiKV

**六个基本命令可以直接使用。非幂等写入在丢回复后仍有重复执行的风险。** redis-cli 7.2.11 和 redis-py 7.1.0 都能通过 RESP2、RESP3 交叉读写，无需调用 `BR.*`。在本轮故障实验中，redis-py 默认重试让一次 `INCRBY` 生效了两次。原生 Valkey 对照也出现了相同结果。

继续保留模块作为对照。下一轮可以评估读多、允许覆盖写的负载。若应用要求断连后自动重试递增且只能生效一次，当前标准入口无法满足，应先解决请求身份和结果确认问题。

## 丢失一条成功回复

[测试脚本](../tests/v1_p2.py)在本机客户端与被测端点之间观察测试流量。每次从一个不存在的键开始，应用只调用一次 `INCRBY key 1`。观察端收到第一条整数回复 `:1` 后关闭客户端连接，保留重连时的命令和回复。最后用另一条直连读取最终值。两种服务的观测一致。

| RESP2 客户端配置 | 实际发出的递增次数 | 调用方看到的结果 | 最终值 |
| --- | ---: | --- | ---: |
| redis-cli | 1 | 退出码 1 | 1 |
| redis-py 默认重试 | 2 | 成功，返回 2 | 2 |
| redis-py 显式关闭重试 | 1 | 连接错误 | 1 |

**连接错误不能证明写入失败。** 对这版 redis-py，实验使用 `retry=Retry(NoBackoff(), 0)` 关闭自动重试。该配置只能避免客户端自行重发，无法恢复丢失的回复。标准 `INCRBY` 没有请求 ID，服务端不能根据两个命令内容相同就判定第二次是重试。并发写入时，仅凭当前值也无法确认某次操作的结果。

## 入口改动与兼容边界

- 原版 P1 可接入 redis-cli。redis-py 默认发送 `CLIENT SETINFO`，在 RESP3 下还请求 `CLIENT MAINT_NOTIFICATIONS`。P1 在第一个未支持的协商命令后断开，两个协议下均未到达 `PING`。P2 对这两项明确返回错误并保持连接。实测客户端继续发出 `PING` 并得到 `PONG`。服务不保存客户端元信息，也没有开启维护通知。
- [命令适配](../src/protocol.rs)明确限制参数形式，沿用槽计算、原有请求解析和 TiKV 事务。[RESP 入口](../src/bin/bifrost-resp.rs)增加整数回包，允许单条请求包含命令名及最多 16 个参数。没有改动存储格式、提交逻辑或引入运行时依赖包。
- 保留 IPv4 回环地址、DB 0、缓存关闭、单连接顺序执行和 5 秒存储执行时限。没有客户端鉴权。非零 DB、`MULTI` 和未支持的会话命令仍会报错并断开，避免后续命令在错误上下文中执行。

| 验证项 | 实测范围 |
| --- | --- |
| `SET key value`、`GET key` | 交换写入方和读取方，核对全部 256 种字节、换行、空字符串与缺失。覆盖写清除 TTL。P2 当时不接受 `SET EX`、`SET NX`。相对期限见 [P3.5 第二轮](p3-set-expiry.md) |
| `INCRBY key delta` | 正负增量、缺失键起算、保留 TTL。非整数、非规范整数和溢出均报错，原值不变。不接受模块的 ID 选项 |
| `EXPIRE key seconds`、`PTTL key` | 有效期、立即过期、毫秒剩余时间、无期限 -1、缺失 -2。不接受 `EXPIRE NX` |
| `DEL key [key ...]` | 单键、同槽 16 键、重复键只计一次。跨槽报 `CROSSSLOT`，原值保持不变 |
| 流水线 | redis-py 使用 `pipeline(transaction=False)`，8 条命令的回复顺序、值和 Python 类型与原生 Valkey 一致。默认事务流水线被拒绝，写入未生效 |

## 重启和不可用

1. 对带 4 秒期限的计数器执行递增，值为 42。停止计算进程，等待半秒后在原端口重启。两次读取间经过约 572 毫秒，剩余期限从 4,000 降至 3,449 毫秒。值仍为 42，到期后读取为空，`PTTL` 为 -2。
2. 保持计算进程运行，停止唯一的 TiKV 实例。读取已确认的数据、写入新键均返回 `storage unavailable`。重启同一数据目录的 TiKV 后，已确认的值仍在，过期键和停机期间尝试写入的键均不存在，新的递增可以跨客户端读回。本轮没有覆盖所有提交中断时序。

## 复现与证据

2026-12-29，基于 `90b4da8` 与 P1 本地代码。测试代码树为 `44be3cde251ebe15327793f74799b084cd3fae8f`，不含后续文档。Darwin 25.5.0 arm64、Rust 1.100.1、Python 3.14.6、Valkey 9.1.0、PD 和 TiKV 8.5.2。使用调试构建。对照组调用 Valkey 原生命令，加载的模块使用内存后端。独立入口只连接新建的单副本 TiKV，初始 owner 和 epoch 均为 1。

准备 [P1 构建与测试工具](p1-entry.md#复现与撤回)、redis-cli 7.2.11，并在独立 Python 环境安装 `redis==7.1.0`。该包仅供客户端验证，[P3.5](p3-value.md) 也使用这一版本。以下脚本自行创建和释放临时实例。

```sh
unset BIFROST_MODULE BIFROST_TEST_PD CARGO_TARGET_DIR
cargo build --locked --lib --bin bifrost-ctl
cargo build --locked --features resp-prototype --bin bifrost-resp
python3 tests/v1_p1.py
python3 tests/v1_p2.py
```

格式与两种配置的 Clippy 通过。默认 Rust 测试 34 项通过，开启原型后 37 项通过，两种配置各跳过 27 项标记为 `ignore` 的用例。最终 P1 互读用时 4.1 秒，P2 对照用时 12.9 秒，均含实例启停。未重跑 P0 的 17 组回归或进行性能压测。

原始证据保存在本机同级目录 `../bifrost-p2-90b4da8/`。握手基线、构建、最终互读和客户端对照分别见 `logs/baseline.log`、`logs/build.log`、`logs/02-v1_p1.log` 和 `logs/02-v1_p2.log`。归档含源码补丁与 `SHA256SUMS`。
