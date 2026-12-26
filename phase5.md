# Phase 5 多类型与 Hash

基线为 `8c58187`。沿用 DB 0、BR. 前缀、二进制参数、槽授权和事务确认规则。单独运行 Python 验收时，按 README 设置 BIFROST_MODULE，并使用对应构建目录的 bifrost-ctl。每项均使用临时数据库。

## P5.0 类型与编码

`BR.TYPE key` 返回 none、string 或 hash，过期视为不存在。原 02 键仍保存 String 的 8 字节绝对期限和任意字节。Hash 使用精确的四字节标记 `42 46 48 01`，比最短的合法旧记录短。04 + 槽号 + 键名保存大端 u64 对象代次、u64 绝对期限、u32 字段数、u32 字段和值总字节数。代次取创建时分区的新 revision，不能为零或超过当前 revision。授权 epoch 只标记交接。不可混用旧模块或旧维护工具。

本机 `cargo test --locked` 27 项常规测试和 `python3 tests/p5_hash.py` 通过，内存与切分 TiKV 均验证空值、二进制标记作为 String 内容和到期。缺失或损坏的头部拒绝读取。

## P5.1 Hash 字段读写、计数与二进制键

`BR.HSET key field value`、`BR.HSETNX`、`BR.HGET`、`BR.HDEL`、`BR.HEXISTS`、`BR.HLEN`、`BR.HSTRLEN`。物理字段为 05 + u16 槽号 + u16 键长 + 键名 + u64 代次 + 字段。字段最长 1024 字节，值最长 1 MiB，每对象最多 1024 个字段且字段名和值合计不超过 4 MiB。写入沿用同键队列，悲观锁定分区、业务键、头部及命令涉及的字段，带期限时同时锁住可能的新代次，再按 PD 时间判断。整笔暂存、服务端预写检查和确认不变。最后一个字段删除时一并删除头部和类型标记。

本机 `python3 tests/p5_hash.py` 双后端通过。覆盖空字段、空值、二进制、覆盖、重复删除、NX、计数、长度和对 String 的类型错误。
