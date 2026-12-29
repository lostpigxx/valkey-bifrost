# Valkey / Redis 兼容范围

V1.0 以首次部署为前提。兼容性探索围绕实际应用要用的 Valkey/Redis 命令、选项和客户端行为展开。Bifrost 的预发布数据、模块命令和 SDK 均可调整。

当前以 Valkey 9.1 加载的模块作为开发基线。[V1-P0 回归](p0-baseline.md)覆盖现有存储路径，标准客户端接入仍待验证。下表描述现有实现和下一阶段的差距。命令注册见 [C 适配层](../src/bridge.c)，参数和路由见 [Rust 协议](../src/protocol.rs)。

| 能力 | 现有入口与边界 | 待验证的问题 |
| --- | --- | --- |
| 连接和键空间 | Valkey 提供连接及 RESP，模块数据命令使用 DB 0 和 BR.* 前缀 | 无前缀标准命令、握手、鉴权、发现、错误与隔离 |
| String、键空间和 TTL | [String](../README.md#单键-string) 与 [同槽操作](../README.md#同槽键空间操作) | 条件 SET、过期精度、空回复、二进制、范围与多键边界 |
| Hash、Set、ZSet、List | [Hash](../README.md#hash-与类型)、[Set](../README.md#set-与同槽集合运算)、[ZSet](../README.md#zset-有序集合)、[List](../README.md#list-列表与队列) | 逐命令与参考版本对照，包括返回顺序、错误和上限 |
| 多键与槽位 | 同槽多键、手动交接、owner 与 epoch 校验 | 逐客户端验证路由与跨槽拒绝，不默认承诺完整集群兼容 |
| 持久化 | TiKV 是 BR.* 数据的持久化后端。内存模式仅供开发 | 重启、分区、恢复、缓存失效和超时行为 |
| 存储扩展 | GETV、MGETV、CAS、APPLYV、RESULT、SLOTSCAN 等沿用 BR.* | 单独记录令牌与回执语义，按使用场景评估保留价值 |

## 接入前须知

当前在同一个 Valkey 进程执行 `SET example a` 和 `BR.SET example b` 会访问两个不同的键空间。原生 `GET`、`FLUSHDB`、RDB 不能用于管理或备份 BR.* 的 TiKV 数据。持久化验证必须显式指定 TiKV 后端。参见[启动说明](../README.md#快速运行)和[存储恢复](operations/recovery.md)。

## 如何验证标准接入

以下是[探索计划](../ROADMAP.md)中的候选场景，均未完成运行验证。

| 阶段 | 范围 | 观察重点 |
| --- | --- | --- |
| V1-P1 | 标准 `SET`、`GET` 基本形式 | 与模块入口顺序互读同一份 TiKV 数据。二进制值、空值和缺失键能正确区分 |
| V1-P2 | 增加 `DEL`、`INCRBY`、`EXPIRE`、`PTTL` | 初选 redis-cli 和 redis-py，调用标准接口交叉读写。记录握手、流水线、重启、过期、断连和重试行为 |
| V1-P5 | 按目标应用挑选下一种数据类型或客户端 | 对照参数、键位置、返回类型、错误、跨槽、上限以及失败前是否产生副作用 |

每条观察都要标明服务端和客户端版本、RESP 版本、实际命令及选项、对应提交和证据。分别记录支持、部分支持、明确拒绝和未验证的情况。仅完成基本形式不能推断所有选项或客户端兼容。后续可按需求加入 valkey-cli、go-redis、Jedis 及鉴权、重定向和重连场景。
