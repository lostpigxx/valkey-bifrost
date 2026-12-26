# P13 同槽混合条件事务

`BR.APPLY n (key token action ...)* [ID id]` 接受 1～8 个不同的同槽键。首键必须是写目标，也是回执的定位键。每项消费一个 P10 令牌和下列动作之一。

| 动作 | 命中时的语义 |
|---|---|
| SET value | 写入 String，清除期限 |
| KEEP value | 写入 String，保留已有期限 |
| PX ms value | 写入 String，设置正毫秒期限 |
| DEL | 删除任意活跃类型 |
| PEXPIRE ms | 设置任意活跃键的正毫秒期限 |
| PERSIST | 取消任意活跃键已有的过期时间 |
| CHECK | 只比较整键版本，允许缺失 |

示例 `BR.APPLY 3 {q}lease <v1> PX 30000 worker {q}job <v2> CHECK {q}done <v3> CHECK ID <id>`，调用方先用 MGETV 检查已存在 job 且 lease、done 缺失。版本条件只证明这些观察在加锁后仍成立。带条件的动作也可交错排列。

沿用 P10 参数和编码上限，值总量至多 4 MiB，合并回执后的提交内容限制 6 MiB。写 String 时仅允许缺失或 String。任一条件过时、删除或改期限时键缺失、取消永久键期限时整笔返回 0。所有条件在生成任何变更之前验证。条件成立后若发生类型错误、溢出或容量错误，整笔拒绝且不留回执。成功返回 1。可选 ID 逐项绑定顺序、动作和二进制参数，沿用 v7 格式。旧工具不认识新增请求，必须统一升级。

本地 `bash tests/conditional.sh` 中 [p13_apply](tests/p13_apply.py) 在内存与切分 TiKV 通过，含 8 个动作、12 路同 ID、末项失败、二进制、两种 RESP、种子 1303 合计 4,000 步独立状态模型、锁内过期、七个断点、三份重算校验和的损坏归档、恢复与回执核对。[真实 Cluster](tests/p13_cluster.py) 验证变长参数的键位置、拒绝跨槽、ASK、MOVED、交接和失效令牌。P10 回执和恢复回归通过。本协议没有跨槽提交、任意脚本和外部系统原子性。
