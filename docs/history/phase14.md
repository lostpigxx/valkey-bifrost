# P14 可恢复的 Python 客户端

[参考实现](../../clients/python/bifrost.py) 仅需 Python 3.10+ 标准库和本地持久 SQLite 文件。支持单一可信明文端点、RESP2、DB 0。示例假设本地 Valkey 已加载模块，独占测试键。请将日志放在应用可持久写入的位置。

```sh
PYTHONPATH=clients/python python3 - <<'PY'
from bifrost import Client, Unresolved
c = Client("journal.sqlite", port=16379)
k = b"{demo}stock"
value, version = c.read("BR.GETV", k)
try:
    answer = c.write("BR.CAS", k, version, int(value or b"0")+1, label=b"restock")
    print(answer.ticket.id, answer.applied)
except Unresolved as exc:
    print("待查", exc.ticket.id)
for ticket in c.pending():
    try:
        print(c.resolve(ticket.id))
    except Unresolved as exc:
        print("待核对", exc.ticket.id, exc.reason)
PY
```

处理上次未决记录时只执行 pending、resolve 循环。反复运行整段示例会创建新的业务请求。read 提供 GETV、MGETV、VERSION、MVERSION、HGETV、HMGETV 和 SLOTSCAN。write 接受 CAS、CASDEL、MCAS、HCAS、CASTTL、APPLY 的完整 BR. 命令和参数，省略 ID。apply 接受多个 (key, token, action, ...) 元组。支持 bytes、UTF-8 字符串和整数。客户端自动分配随机请求 ID，默认 1 小时，最长 24 小时，依赖客户端时钟与 PD 大致同步。

客户端在发送前写入 ID、首键、命令名和应用标签，提交 SQLite 事务后只发送一次。0 也是终态。服务端明确拒绝抛 ServerError。断连、超时、UNKNOWN、非预期回复或结果落盘失败抛 Unresolved，保留待查记录。resolve 返回本地终态，或仅用原始首键发一次 BR.RESULT WITHSTATUS。查不到、过期、路由变化和查询错误继续保留未决记录。发送前崩溃也可能留下永久未决记录，需要业务对账。

[版本回执](../../tests/p16_versions.py) 覆盖 applyv、带版本的 Result、未决批量对账和强制复核。旧日志首次打开时自动新增 grants 表。APPLYV 成功结果还需通过 V1 格式、CRC、原始首键、键名去重和同一存储身份检查。回复损坏时保留未决状态，用原请求 ID 查询。每个逻辑后端使用独立日志。所有终态均按历史结果保留，日志无自动清理，需按应用保留策略管理。历史成功不证明当前值仍存在，尤其在从旧备份恢复后。客户端没有自动重定向、认证、连接复用或业务副作用去重。标签和键名以明文保存。测试入口为 `bash tests/conditional.sh` 中的 [p14_client](../../tests/p14_client.py)，覆盖真实调用进程退出、双后端并发、本地重开、损坏回复、0/1 丢确认和查询失败。
