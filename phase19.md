# P19 共享控制库与安全接管

基线 `676d350`。P18 控制库必须独立保存且只有一个写入源。P19 增加经独立 Valkey/Bifrost 访问的 TiKV 控制集群，沿用同槽条件事务和回执。源、目标和控制集群各自提交，不提供跨集群原子事务。

## P19.0 冻结、旧副本和控制库回退负对照

运行 [python3 tests/p19_gap.py](tests/p19_gap.py) 通过。临时 Valkey 内存实例中，原 SQLite 库冻结，独立副本仍为 active。用冻结前的备份还原原库后，业务标记保持原样，旧 Worker 能新登记一次入队。另一份副本随后因进度不同而拒绝。这验证了 P18 的单一可信库前提。

## P19.1 可替换的控制日志与 SQLite 兼容

[日志接口](clients/python/bifrost_control.py) 要求创建、快照、完整有序历史和条件编辑。保留原文件格式和路径 API，管理命令支持注入实现。运行 [python3 tests/p19_storage.py](tests/p19_storage.py)、`python3 tests/p18_control.py` 和 `python3 tests/p18_admin.py` 均通过，包含原接口读取、主动中断回滚、路径冲突、竞争接管和重复确认。

## P19.2 独立 TiKV 控制库与原子追加

[Authority](clients/python/bifrost_authority.py) 固定控制集群的 V1 cluster 和 restore，拒绝内存控制端和与业务端共用 PD。以 `{bfc19:<流名hex>}:` 为独占键空间，head 和不可变序号页在同一笔带 ID 的 APPLYV 中提交。只有从原 head 读取的版本可以推进它。写竞争返回 InFlight，编辑体不重跑。每个条目最多 3 页，每页 900,000 字节，含摘要和随机追加标识。读取历史时从固定末端核对序号、父摘要、每页完整性和规范编码。沿用服务端悲观锁、预写、授权、版本和提交确认。

[python3 tests/p19_ledger.py](tests/p19_ledger.py) 通过。两个 Valkey 连接同一切分 TiKV，验证落后编辑、重复创建、异库拒绝、1 MiB 随机输入十六进制展开的多页记录、中间页损坏、历史缺失。Bifrost 和 SQLite 两类目标均完成跨进程端点投递、对账和代次切换。

## P19.3 独立进程竞争登记与接管

[python3 tests/p19_workers.py](tests/p19_workers.py) 通过。16 个独立进程各持自己的客户端日志，连接两个控制入口，在同一历史位置同时提交。仅一笔登记生效。原进程未发送业务帧，冻结后 16 个进程共同续接，历史只出现一组切换、双端隔离与激活。16 个旧句柄均拒绝入队，新句柄写入可复读。

## P19.4 控制请求回执与不可变序号核对

[python3 tests/p19_results.py](tests/p19_results.py) 通过。客户端在发出控制命令前保存 ID 和包含集群、流、序号、随机 nonce 与摘要的标签。CLI control-pending 枚举本地未确认请求，control-result 按原 ID 查询。另一节点也能凭完整原 Ticket 查证。精确的不可变条目可在回执缺失后证明成功。旧位置已被其他请求占用且原回执缺失时仍为 pending，只有原条件失败回执才是 conflict。畸形或矛盾证据阻止继续。诊断不重发或修改业务、控制历史及客户端记录。

## P19.5 控制权限与未发出请求的隔离

[python3 tests/p19_fencing.py](tests/p19_fencing.py) 保留登记、绑定 ID 和业务帧三种真实请求，另一个进程端点先冻结并条件切换，迟到的原帧全部被拒绝。新代次同名任务仅出现新值。断开控制链路时没有发出业务写入。冻结只停止新登记。已经绑定的命令仍可在切换前提交，必须按 P18 的原始标记和证据核对。
