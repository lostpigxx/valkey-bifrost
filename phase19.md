# P19 共享控制库与安全接管

基线 `676d350`。P18 控制库必须独立保存且只有一个写入源。P19 增加经独立 Valkey/Bifrost 访问的 TiKV 控制集群，沿用同槽条件事务和回执。源、目标和控制集群各自提交，不提供跨集群原子事务。

## P19.0 冻结、旧副本和控制库回退负对照

运行 [python3 tests/p19_gap.py](tests/p19_gap.py) 通过。临时 Valkey 内存实例中，原 SQLite 库冻结，独立副本仍为 active。用冻结前的备份还原原库后，业务标记保持原样，旧 Worker 能新登记一次入队。另一份副本随后因进度不同而拒绝。这验证了 P18 的单一可信库前提。

## P19.1 可替换的控制日志与 SQLite 兼容

[日志接口](clients/python/bifrost_control.py) 要求创建、快照、完整有序历史和条件编辑。保留原文件格式和路径 API，管理命令支持注入实现。运行 [python3 tests/p19_storage.py](tests/p19_storage.py)、`python3 tests/p18_control.py` 和 `python3 tests/p18_admin.py` 均通过，包含原接口读取、主动中断回滚、路径冲突、竞争接管和重复确认。
