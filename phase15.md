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

每次转换以 MGETV 读取五键，APPLY 同时校验变更和未改动的键。renew 用 CASTTL 校验实际租约。令牌覆盖持有者、期限变更和删除重建产生的版本变化。续期后必须使用新的 Lease。失去租约会抛 LostLease，立即停止旧任务的确认、拒绝与续期。任务失败可调用 nack，过期由下一次 claim 处理。最后一次租约自然过期后，下次尝试领取才转死信。重投策略不自动执行。

`ids()` 与 `ids(dead=True)` 用 SLOTSCAN 分页获取候选，要求读取全部键名的权限。take 按扫描顺序尝试领取，允许返回空。每页独立快照，并发插入可能留到下一轮，不能承诺 FIFO 或公平性。按已知 ID 调用 claim 无需扫描。禁止与直接操作这些键的其他应用混用。终态和本地日志均不自动清除。

[队列契约测试](tests/p15_queue.py) 在内存及双 Valkey 实例共用切分 TiKV 的环境通过。包含 12 路争用、二进制与空载荷、续期后旧句柄失效、超限死信、重投、分页、损坏状态拒绝。每后端四个并发客户端完成 20 个任务，逐个核对任务 ID 恰好一次。
