# Valkey / Redis 兼容范围

V1.0 以首次部署为前提。兼容目标是已声明的 Valkey/Redis 命令、选项和客户端行为。Bifrost 的预发布数据、模块命令和 SDK 均可调整。

当前以 Valkey 9.1 加载的模块作为开发基线。下表描述现有实现和下一阶段的差距，尚未完成拆分后运行验收。命令注册见 [C 适配层](../src/bridge.c)，参数和路由见 [Rust 协议](../src/protocol.rs)。

| 能力 | 现有入口与边界 | V1.0 需要确认 |
| --- | --- | --- |
| 连接和键空间 | Valkey 提供连接及 RESP，模块数据命令使用 DB 0 和 BR.* 前缀 | 无前缀标准命令、握手、鉴权、发现、错误与隔离 |
| String、键空间和 TTL | [String](../README.md#单键-string) 与 [同槽操作](../README.md#同槽键空间操作) | 条件 SET、过期精度、空回复、二进制、范围与多键边界 |
| Hash、Set、ZSet、List | [Hash](../README.md#hash-与类型)、[Set](../README.md#set-与同槽集合运算)、[ZSet](../README.md#zset-有序集合)、[List](../README.md#list-列表与队列) | 逐命令与参考版本对照，包括返回顺序、错误和上限 |
| 多键与槽位 | 同槽多键、手动交接、owner 与 epoch 校验 | 逐客户端验证路由与跨槽拒绝，不默认承诺完整集群兼容 |
| 持久化 | TiKV 是 BR.* 数据的持久化后端。内存模式仅供开发 | 重启、分区、恢复、缓存失效和超时行为 |
| 存储扩展 | GETV、MGETV、CAS、APPLYV、RESULT、SLOTSCAN 等沿用 BR.* | 按实际需求决定扩展是否进入 V1.0，独立记录令牌与回执语义 |

## 接入前须知

当前在同一个 Valkey 进程执行 `SET example a` 和 `BR.SET example b` 会访问两个不同的键空间。原生 `GET`、`FLUSHDB`、RDB 不能用于管理或备份 BR.* 的 TiKV 数据。持久化验证必须显式指定 TiKV 后端。参见[启动说明](../README.md#快速运行)和[存储恢复](operations/recovery.md)。

下一阶段从最小标准命令集开始。每项记录参考版本、命令和选项、键位置、RESP2/RESP3 返回、权限、错误、容量限制、对应测试、验证提交与结果。当前没有对外承诺完整 Redis 命令集或现成客户端无修改替换。详见[路线图](../ROADMAP.md)。
