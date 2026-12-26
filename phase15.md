# P15 带租约的同槽任务队列

[Queue](clients/python/bifrost_queue.py) 用 [P14 客户端](phase14.md) 组合已有协议。在独占的队列命名空间中运行。示例使用已加载模块的本机 Valkey，端口 16379。

```sh
PYTHONPATH=clients/python python3 - <<'PY'
from bifrost import Client
from bifrost_queue import Queue
client = Client("tasks.sqlite", port=16379)
queue = Queue(client, b"images")
job = b"preview-001"
if queue.enqueue(job, b"image bytes", limit=3):
    lease = queue.claim(job, 30000)
    if lease is not None:
        lease = queue.renew(lease, 60000)
        queue.ack(lease, b"thumbnail bytes")
print(queue.state(job).result)
PY
```

## 状态与边界

队列和任务 ID 均为 1～128 字节。键名以 `{bfq:队列名的十六进制}:记录类型:任务ID的十六进制` 编码。一个队列占一个槽，所有状态键均为 String。任务和结果为二进制，单值遵守模块 1 MiB 上限。

| 状态 | 持久记录 | 转换 |
|---|---|---|
| 空 | 无 | enqueue 首次写入 job 和 count |
| 可领取 | job、count | claim 以新随机持有者建立有期限的 lease，同一事务增加次数 |
| 处理中 | job、count、lease | renew 取得新版本。ack 同事务删除三键并保存 done，nack 主动释放或转死信 |
| 已完成 | done | 永久保留结果并阻止同名任务再次入队，允许空结果 |
| 死信 | dead | 保留原始载荷。redrive 显式移回可领取并重新设置次数上限 |

每次转换以 MGETV 读取五键，APPLY 同时校验变更和未改动的键。P15 最初使用 CASTTL 续期。[P16](phase16.md) 改用 APPLYV 校验全部五键并轮换随机持有者，原始回执只能恢复当次签发的版本。令牌覆盖持有者、期限变更和删除重建产生的版本变化。续期后必须使用新的 Lease。失去租约会抛 LostLease，立即停止旧任务的确认、拒绝与续期。任务失败可调用 nack，过期由下一次 claim 处理。最后一次租约自然过期后，下次尝试领取才转死信。重投策略不自动执行。

`ids()` 与 `ids(dead=True)` 用 SLOTSCAN 分页获取候选，要求读取全部键名的权限。take 按扫描顺序尝试领取，允许返回空。每页独立快照，并发插入可能留到下一轮，不能承诺 FIFO 或公平性。按已知 ID 调用 claim 无需扫描。禁止与直接操作这些键的其他应用混用。终态和本地日志均不自动清除。

[队列契约测试](tests/p15_queue.py) 在内存及双 Valkey 实例共用切分 TiKV 的环境通过。包含 12 路争用、二进制与空载荷、续期后旧句柄失效、超限死信、重投、分页、损坏状态拒绝。每后端四个并发客户端完成 20 个任务，逐个核对任务 ID 恰好一次。

## 故障处理

- 任何写入都可能抛 Unresolved。调用 `client.resolve(exc.ticket.id)` 查原始结果。领取的回执可用 `queue.recover_claim(job, exc.ticket)` 重新核对持有者和当前版本。已过期、被接管或已完成时停止使用旧租约。对于 take 的未决记录，ticket.key 包含租约键，末个冒号之后为任务 ID 的十六进制编码。日志含持有者随机值，应限制访问。
- 领取后崩溃会消耗一次尝试。任务可以重投。不要用租约宣称外部业务只执行一次。对外写入应使用独立的业务去重键，避免把 Bifrost 的请求 ID 当作外部系统的事务保证。
- 交接或备份恢复后重新核实授权和业务事实。备份中的租约保留绝对期限，旧句柄因版本变化无法直接确认。日志里的历史终态不代表从更早快照恢复的目标已经包含该写入。丢失 PD 身份、日志丢失以及跨系统原子性不在验证范围。

[恢复演练](tests/p15_recovery.py) 已在独立的切分 TiKV 环境通过。对领取和确认分别丢弃提交确认，在领取后杀死独立 Python 进程，并让旧确认在锁前暂停至租约到期、继任者领取。另一次在预写后杀掉 Valkey，检查未决结果保持 MISSING，原任务与租约仍完整。槽交接及新集群导入后逐一检查可领取、处理中、完成、死信四种状态，确认旧句柄失效、TTL 未重置及回执保留。

## 本地复现与结果

在仓库根目录按 [README](README.md#正确性验收) 准备好依赖，运行 `bash tests/conditional.sh`。脚本切换 release 与 fault 构建，不继承已有 PD 地址。使用临时日志目录、Valkey 和 TiKV。故障用例只终止测试自己启动的进程。

- [队列模型](tests/p15_model.py) 种子 1515，两个后端各 1,000 步，每步通过独立连接核对五个原始键，14 种状态与动作组合全部通过。
- [持久化重启](tests/p15_restart.py) 使用 release 模块，在确认已提交、SQLite 记账前模拟调用方中断，再实际终止 TiKV，检查热缓存无法提供未验证的结果。重启 TiKV 与 Valkey 后核对多类型快照、Hash 投影、未续期的绝对时限、有效及失效的租约版本，并恢复 ACK 回执。全部通过。
- README 条件写示例、P14 与本页的 Python 示例已用隔离 Valkey 实际执行。常规与 fault-injection 两组全目标 Clippy 均通过。

## P10～P15 合并验收

以 `d1855c6` 为升级基线，按 [README 的本地入口](README.md#正确性验收) 验收最终代码，未使用 GitHub Actions。P3 的 correctness.sh、leader.py，P4 的种子 460、32 轮、每轮 128 步，P5～P10 各自的完整脚本，以及 P11～P15 的 conditional.sh 全部通过。

- Rust 常规测试 34 项通过，另有 23 项真实存储测试分别在普通和切分 TiKV 运行通过。P4～P10 共 1,136 组有界并发历史、18,176 个事件通过线性化检查。
- P10、P13、P15 三套新增状态模型共 26,000 步通过。P10、P12、P13 共 49 个提交断点通过。P10 三副本丢多数后观察到 UNKNOWN 随后查到 COMMITTED，主节点故障后观察到 UNKNOWN 随后查到 MISSING。后者保留未决，不根据缺失自动重放。
- 首轮历史回归中，P9 的 p9_diff 在两后端的差分均通过后，最终 Region 边界断言失败。首轮未输出实际边界，无法确认原因。未改该用例，单套复跑和最终全套复跑均通过。P10 首轮测试问题、暂存后崩溃影响其他槽的问题与修复见 [P10 记录](phase10.md)。
- 这些检查仅覆盖指定种子、本机临时集群、进程及网络故障模拟。未验证真实断电、跨机房灾备、生产认证环境或无限历史。
