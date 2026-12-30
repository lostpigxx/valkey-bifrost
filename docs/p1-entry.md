# V1-P1　更换协议入口能否复用 TiKV 内核

本文记录 P1 时的命令范围。后续入口的命令、握手行为与重试限制见 [V1-P2 客户端对照](p2-clients.md)和 [V1-P3.5 标准 SET 期限写入](p3-set-expiry.md)。

**基本读写可以复用，值得继续做 V1-P2。** 独立 Rust 进程和 Valkey 模块先后读写了同一份 TiKV 数据。去掉独立进程后，P0 模块仍能读取已确认的值。保留模块作为对照，暂不选定最终架构。

## 为什么试独立入口

[Valkey 模块 API](https://valkey.io/topics/modules-api-ref/) 的 `CreateCommand` 会拒绝已占用的名字，`RegisterCommandFilter` 可以在执行前改写命令。我们给临时 Valkey 9.1.0 加载 P0 模块和一个仅改写 `GET`、`SET` 的过滤器，观察同一个二进制键。

| 操作 | 观察 |
| --- | --- |
| `SET` 写入后分别用 `GET` 和 `BR.GET` 读取 | 两者读到相同字节。停止进程，去掉过滤器重启，只有 `BR.GET` 能读到原值 |
| 对已写入的键执行 `SETNX` | 返回 1。随后 `MGET` 读到本地值，`GET` 仍读到 TiKV 中的值 |
| 查询命令和键位置 | `COMMAND GETKEYS` 对两种读取都找到同一个键，但 `COMMAND INFO GET` 仍返回原生的 `readonly`、`fast` 标记，`BR.GET` 则标记为阻塞模块命令 |
| 调整临时实例的命令权限 | `ACL DRYRUN … GET` 按原生命令判断，实际读取按改写后的命令判断。分别只允许其中一种读取时，预检和执行结果相反 |
| 在事务和脚本里调用 `GET` | 排队后在 `EXEC` 中报错，脚本调用也被拒绝 |

只改写这两个名字无法保证单一键空间。若以后重试宿主方案，应同时处理允许调用的命令、权限、命令发现和执行上下文。此次没有排除其他 Valkey 端方案。过滤器仅用于本次对照。

## 独立入口实验

2026-12-29，基于 `90b4da8`，代码和测试对应的 Git 树为 `60479c22592ad863b4511723aebeb30ab4f79f47`，不含后续文档。使用 Darwin 25.5.0 arm64、Rust 1.100.1、Apple Clang 21、Python 3.14.6、Valkey 和 valkey-cli 9.1.0、PD 和 TiKV 8.5.2。每轮新建本机单副本空库，计算进程依次运行。初始 owner 和 epoch 均为 1，缓存关闭。

| [互读用例](../tests/v1_p1.py) | 结果 |
| --- | --- |
| 独立入口连续两次写同一个键，退出后由模块读取 | 空键、空值、含零字节和换行的键值、二进制哈希标签、4 KiB 键和 1 MiB 值均逐字节一致 |
| 模块覆盖后退出，再启动独立入口 | 读到模块写入的新值。缺失键在 RESP2 返回 `$-1`，在 RESP3 返回 `_`，均不同于空字符串 `$0`。valkey-cli 以 RESP2 写入、RESP3 读取均通过 |
| 读取 Hash，覆盖有 TTL 的 String | Hash 返回 `WRONGTYPE`，原字段完整。流水线中的 `SET` 和 `GET` 按序回包，模块确认覆盖后的 `BR.PTTL` 为 -1 |
| 传入 `SET NX`、`SET EX`、超限键值、非法帧、`BR.SET`、`SETNX`、`MULTI` 或 `SELECT 1` | 请求被拒绝。无效会话或非法帧后同批发送的写入未执行，模块复查缺失键仍不存在 |
| 将 `{demo}` 对应的 903 槽交给 owner 2、epoch 2 | 旧入口对带标签的二进制键读写均返回 `FENCED`，新持有者读到交接前的值 |

分别使用当前默认构建和改动前的 P0 模块作为对照。两轮都使用调试构建，整套互读检查用时 7.6 秒和 6.0 秒，含临时集群启停。两次用时只说明复核成本。格式检查、两种配置的 Clippy 均通过。默认 Rust 测试 34 项通过，开启原型后 36 项通过，两种配置均跳过 27 项标记为 `ignore` 的用例。本轮未重跑 [P0 全部存储回归](p0-baseline.md)。

## 复现与撤回

准备可用的 Rust 和 C 工具链、Python 3、`valkey-server`、`valkey-cli`、`pd-server`、`tikv-server`。按以下顺序在仓库根目录执行。脚本使用回环端口、临时目录和空库，自行停止进程。

```sh
unset BIFROST_MODULE BIFROST_TEST_PD CARGO_TARGET_DIR
cargo build --locked --lib --bin bifrost-ctl
cargo build --locked --features resp-prototype --bin bifrost-resp
python3 tests/v1_p1.py
```

独立使用时运行 `target/debug/bifrost-resp 127.0.0.1:2379 6380`，只连接专用的本机测试 PD。服务仅监听 IPv4 回环地址，固定 DB 0，未实现客户端鉴权。它接受 RESP 批量字符串数组，支持 `PING`、`SELECT 0`、`HELLO` 协商 RESP2/3 以及基本 `SET key value`、`GET key`。不支持的命令或会话选项会返回错误并关闭连接。槽授权不能替代客户端鉴权。

- [入口](../src/bin/bifrost-resp.rs)负责连接管理、帧边界、协议协商和回包。最多同时处理 64 个连接，每连接串行。读取一帧限 30 秒，存储执行和回包各限 5 秒。写入执行超时返回 `UNKNOWN`，断连后提交结果仍可能未知。
- [请求适配](../src/protocol.rs)复用槽算法和模块语义。两个入口调用同一个 [Store::execute](../src/storage.rs)。没有增加依赖包、存储格式或事务实现。运行独立入口不需要 Valkey 进程，[构建](../build.rs)仍会编译 C 适配层。
- 撤回时停止独立进程，按默认配置构建并加载模块，继续使用 `BR.*`。当前同版本实验无需迁移数据。下一步用两种普通客户端验证握手、过期、断连和重试，再评估独立维护这些行为的成本。尚未测量吞吐或尾延迟。

本机私有归档 `../bifrost-p1-90b4da8/` 包含实际运行的源码补丁、过滤器实验和日志。按 `SHA256SUMS` 校验。主要记录为 `logs/route.log`、`logs/final-build.log`、`logs/final-candidate.log` 和 `logs/final-control.log`。
