# Phase 6 Set 与同槽集合事务

基线为 `676289c`。沿用 DB 0、BR. 前缀、二进制键、悲观事务、锁后当前读、PD 时间和提交确认。所有验收只在本机隔离的临时 Valkey 和 TiKV 上执行。运行独立 Python 脚本前按 README 设置 BIFROST_MODULE 和 PATH。故障注入产物仅用于测试。

## P6.0 提取集合对象布局与生命周期

[object.rs](src/storage/object.rs) 统一处理类型与头部的关联校验、对象代次、字段键、类型查询和整键期限。保留旧版 String 和 Hash 的编码。缺少头部、标记不符或代次超过分区版本时拒绝读取。

本机 `cargo test --locked` 28 项通过，`python3 tests/p5_hash.py` 双后端和 `python3 tests/p5_restore.py` 跨临时集群通过，包括旧槽根、二进制数据、16 行旧代回收和 12 份损坏输入。
