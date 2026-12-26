# P16 业务提交与故障恢复

基线 `f4132f9`。限定单一 Bifrost DB 0、同槽和受控命名空间。客户端以快照准备变更，服务端取得全部悲观锁后校验令牌、所有者、期限和容量，同事务保存业务变更和结果。TiKV 的预写检查与提交确认保持启用。

## P16.0 事务身份与故障恢复契约

| 身份 | 范围与约束 |
|---|---|
| 请求 ID | 原始首键、截止时间和随机 nonce。0 与 1 都是终态，历史成功不授予当前写权限 |
| 租约 | 队列、任务、一次签发的随机值和该次事务产生的版本。续期废止上次签发，恢复不得借用后来版本 |
| 业务操作 | 队列内永久 operation_id，绑定任务、结果、按顺序编码的业务意图和事件。相同请求恢复历史结果，异参拒绝 |
| 事件 | 队列、业务操作和序号。任务确认、业务修改与发件箱记录必须全部生效或全部不生效 |

外部投递允许重复，接收方按稳定事件身份去重。UNKNOWN、断连、MISSING、过期均不能证明未提交，不自动重发。恢复旧备份后先核对目标实际记录。基线用 [租约回归](tests/p16_lease.py) 验证，原领取回执在续期后应被拒绝的断言失败，已有旧句柄直接 ACK 拒绝。

## P16.1 续期轮换持有者并拒绝历史领取回执

在同一条件事务内校验队列五键并以新持有者写入新期限，保留任务及尝试次数。[回归用例](tests/p16_lease.py) 由失败转为在内存和切分 TiKV 通过。P15 队列两后端的 12 路竞争、过期接管、死信和重投也通过。

## P16.2 条件提交后版本、不可变回执与签发校验

新增 `BR.APPLYV n (key token action ...)* [ID id]`，沿用 [APPLY 动作](phase13.md)，支持 1～12 项，最多 64 参数。成功返回 [1, 依次对应的版本数组]，CHECK 原样返回，删除给出缺失版本。冲突返回 [0, 空数组]。只从事务待提交记录生成版本，带 ID 时 03/FFFA 保存版本和规范请求并带独立 CRC，含该记录时归档使用 BFRST008。旧命令和 1～7 版备份继续兼容。先停流统一升级工具、模块及客户端。

Python applyv 的 Result.versions 按原顺序保存在 SQLite 的 grants 表。新领取和续期使用该版本，恢复必须同时匹配当前随机持有者和原始版本。旧日志缺少版本时不能恢复操作权。两后端、RESP2/3、12 个同分区键、同 ID 竞争、真实 Cluster 交接、P15 恢复及 8 份损坏归档验证通过。

## P16.3 任务确认与同槽业务变更原子提交

Queue.ack 可附加最多 7 个不同业务键的 SetValue、Adjust 或 Check。通过 queue.business_key 映射到独立的 data 命名空间。Adjust 对缺失按零计算，保留既有期限，仅接受规范有符号 64 位整数和明确上下限。SetValue 可指定旧值或缺失条件。客户端先读后计算，最终由同一笔事务校验任务五键和业务键。条件冲突抛 ConditionFailed，失去租约抛 LostLease。

[p16_business](tests/p16_business.py) 在内存和双实例切分 TiKV 通过。核对整数边界、错误类型、末项前提失败和重复目标的原子性。12 个任务争 1 件库存，只有一笔同时完成任务并增加积分。

## P16.4 业务操作身份、参数冲突与长期结果查询

Queue.complete 使用队列内 1～128 字节的 operation_id，永久保存按顺序编码的业务意图、任务 ID 与结果。相同业务 ID 和参数返回原 Completion，不重复修改数据。不同任务、动作顺序、金额或结果报 OperationConflict。lookup 只查询业务记录，不延长请求回执有效期。业务标记和 done 都无自动过期。业务记录使用有版本的规范 JSON，二进制转十六进制，编码后上限 1 MiB。

[p16_idempotency](tests/p16_idempotency.py) 两后端 12 个客户端各自使用独立日志同时提交，积分只增加一次。历史查询、参数冲突、超限与损坏标记拒绝通过。

## P16.5 事务发件箱、投递租约与消费确认

每个事件按队列、业务 ID 和从 0 开始的序号定位，完整二进制主题和载荷写入不可变业务记录，pending 状态与其同时发布。生产者要求业务动作数加两倍事件数不超过 6。投递使用独立租约，确认可在同槽附加 9 项业务动作。已投递状态永久保留。扫描返回候选，每次领取重新核对状态。

[p16_outbox](tests/p16_outbox.py) 两后端通过。验证末项失败不发布、占用投递键整笔拒绝、12 路竞争、失效句柄、重复投递、原子消费、外部 SQLite 收件箱按事件 ID 去重，以及历史业务请求不会再次发布。

## P16.6 Python 客户端对账和各类回执恢复

Client.reconcile 只对当前未决记录发送 RESULT 查询，返回 Result 或 Unresolved 列表。resolve(id, refresh=True) 即便本地已有结果也复核服务端回执，拒绝用不一致的结果覆盖日志。Queue.recover_claim、recover_renew 和 Outbox.recover 验证日志、原始首键、随机身份、当前内容和版本。recover_complete 还要复核业务记录。恢复领取不等于排他地交出客户端日志，请只允许受控的恢复者使用该日志。

[p16_sdk](tests/p16_sdk.py) 在切分 TiKV 注入领取、续期、业务完成、事件领取、投递续期和消费确认共 6 次丢失确认，重开旧格式日志、6 路同时恢复同一回执均通过。MISSING 和损坏回复保留未决。P14 旧客户端测试通过。

## P16.7 恢复代次隔离与业务快照对账

queue.audit(operation_id) 先定位目标，再在一个 MGETV 快照中复核不可变记录、任务五键和事件状态，返回 Completion 与各事件的 pending、leased 或 delivered。没有业务记录返回 None，不证明请求失败。recover_complete 要求原回执可确认且快照一致。

[p16_restore](tests/p16_restore.py) 通过。对同一批在途租约做槽交接、旧备份和完整备份恢复。已归档的随机持有者仍在，旧签发版本的句柄和原始领取回执都不能获取新的权限。旧备份中缺少的后续提交只能查到本地历史，强制对账保持未决。核验文件后再引入缺失事件，审计正确拒绝。SDK 故障回归通过。

## P16.8 订单、库存、积分和事件的独立模型与并发历史

[模型](tests/p16_model.py) 在内存与切分 TiKV 分别执行种子 16001～16004，每个种子 6,250 步，共 50,000 步通过。每步用独立连接检查任务、库存、积分、订单、事件和消费计数。首轮每条命令建立连接，测试机耗尽临时端口并报 Errno 49。模型测试改为每条序列持有独立测试连接，完整重跑通过。生产 SDK 的连接方式未变。

[并发历史](tests/p16_history.py) 用两个 Valkey 和四个客户端提交已准备好的协议请求。同 ID 重试、两个订单竞争最后一件库存、释放或续期租约与快照查询相互交错。种子 1661 的 1,024 组、16,384 个事件全部通过线性化搜索，检查器拒绝双卖、释放后提交和不一致积分三个反例。额外核对回执版本和业务终态。

## 使用和恢复边界

先看 [订单示例](README.md#同槽订单处理) 和 [队列生命周期](phase15.md)。Python 3.10+ 使用 `PYTHONPATH=clients/python`。队列、任务、业务键名、操作 ID 与事件主题均为 1～128 字节的 bytes。业务数据可以包含空字节。用 `q.business_key(name)` 取得该队列内业务 String 的真实键名，保留其余内部键给队列使用。

| 业务动作 | 条件和写入 |
|---|---|
| `SetValue(name, value, expected=...)` | 省略 expected 时允许任意旧值，None 要求缺失，bytes 要求字节相等。写入后清除 TTL |
| `Check(name, expected)` | 比较字节或要求缺失，保留原值和期限 |
| `Adjust(name, delta, minimum=..., maximum=...)` | 结果在闭区间内才能写入，默认采用有符号 64 位范围，保留 TTL |
| `Event(topic, payload)` | 按传入顺序生成稳定事件 ID，通过 complete 的 events 参数提交 |

用 `q.ack(lease, result, changes=...)` 确认任务并修改业务数据。需要跨请求查询时用 `q.complete(lease, operation_id=op, result=result, changes=changes, events=events)`。每笔最多 12 个不同同槽键，首个动作必须写入。complete 可附带最多 3 个事件，且 `len(changes) + 2 * len(events) <= 6`。业务记录的 1 MiB 限制计入十六进制展开和格式开销。另有写入值合计 4 MiB、含回执和内部键的变更合计 6 MiB 上限。

### 断连和租约恢复

1. 捕获 `Unresolved` 后保留异常携带的 ticket。进程重启时用同一个持久化 SQLite 文件打开 Client，通过 `client.pending()` 找到未决请求。用 `client.reconcile()` 批量查询，逐一处理 Result 或 Unresolved。全过程不重发写入。
2. 用 `client.resolve(ticket.id, refresh=True)` 复核特定回执。默认请求保留一小时。冲突结果 0 只表示该请求没有应用变更，其他请求仍可能完成同一业务。MISSING、回执过期或查询失败均需保留疑义。用 `q.lookup(op)` 查看永久业务记录，`q.audit(op)` 同时核对任务和事件，`q.recover_complete(ticket)` 用于提交回执与业务事实的联合确认。恢复旧备份后，本地成功历史可能超出目标快照。强制复核失败会抛出 Unresolved，原有终态仍会保留，不会重新进入 pending 列表。恢复者要单独跟踪这些差异。
3. 领取和续期分别用 `q.recover_claim(job, ticket)`、`q.recover_renew(job, ticket)`。正常续期必须替换为返回的新句柄。遇到 LostLease 立即停止该次处理。备份恢复或槽交接后，旧租约可能仍占用任务，等它过期后才能重新竞争。
4. 对 `q.outbox.pending()` 扫描出的每个候选，用 `claim(event_id, ms)` 竞争。持有者可用 `renew(delivery, ms)` 续期、`nack(delivery)` 释放或 `ack(delivery, changes=...)` 确认。领取和续期回执均用 `q.outbox.recover(event_id, ticket)` 恢复。每队列有一条逻辑投递流，扫描无顺序保证，可能返回正在投递的候选。领取未成功时跳过候选，重复扫描以处理新事件和到期租约。外部接收方应将完整 event_id 的去重记录和自身业务变更一起持久化，尤其要覆盖外部已成功而本地确认丢失的情形。

SQLite 日志含明文标识、持有者和版本。限定受控本地磁盘、独立后端和可信调用者。示例客户端直连单一端点，无认证或自动路由。业务记录、完成标记、投递终态及本地日志不会自动清理，需一并规划保留和恢复。审计只保证记录与任务、事件状态的快照一致性，业务值之后可能被其他订单修改。跨槽提交、跨系统恰好一次、任意时间长度的故障组合均未保证。

## P16.9 提交故障、三副本恢复与本地合并验收

[故障矩阵](tests/p16_faults.py) 从 SDK 取得发送前的真实命令和日志。任务领取、续期、带业务数据的确认、业务完成、条件冲突、事件发布、投递领取、投递续期、释放和消费确认共 10 类，每类覆盖 one_pc、locked、staged、prewritten、lost_ack、primary 和 partial。70 个断点全部通过。比较故障前后快照、每个回执版本、缓存、库存 TTL、槽检查结果和后续写入。只凭恢复后的回执和一致快照判定结果。

在三投票副本上分别中断发布和消费。暂停两个副本和终止 Leader 的演练均通过。允许实际提交结果随故障时序变化，要求确认成功与查询结果相符，恢复时逐键核对完整提交或未写入状态。本次观察到的结果为发布 COMMITTED、消费 MISSING。后者依旧保留待查请求。

复核中发现 Python SDK 仅按十六进制长度和数量检查回执版本，内容损坏时会错误地将结果记为成功。新增 [SDK 回归](tests/p16_sdk.py) 先复现，再校验 V1、CRC、首键、重复键和存储身份。六类异常回复均保留未决，收到合法回执后恢复。损坏的本地版本分隔符也会被拒绝。

### 本地复现和结果

在仓库根目录按 [测试环境说明](README.md#正确性验收) 准备 Rust、Python、Valkey、PD 和 TiKV。全部在本机临时目录和回环地址执行，未调用 GitHub Actions。

| 入口 | 本次结果 |
|---|---|
| [bash tests/phase16.sh](tests/phase16.sh) | 通过。格式、普通及故障配置 Clippy、32 项 Rust 单元测试、双后端、真实 Cluster、版本回执、业务事务、模型、并发、丢确认、恢复和故障矩阵 |
| [bash tests/conditional.sh](tests/conditional.sh) | P11～P15 通过。校验修复后另行重跑 release 模块的 [服务重启](tests/p15_restart.py) 及 README 订单示例两次，均通过 |
| [bash tests/correctness.sh](tests/correctness.sh) 和 [python3 tests/leader.py](tests/leader.py) | P3 通过。默认跳过的 18 项 Rust 库集成测试在单 Region 与切分 TiKV 中分别通过 |
| [bash tests/phase4.sh --seed 460 --rounds 32 --steps 128](tests/phase4.sh) | P4 通过，4,096 次操作及 32 次故障 |
| 依次运行 `bash tests/phase5.sh` 至 `bash tests/phase10.sh` | P5～P10 全部通过 |

以上是固定输入、有限并发历史与指定断点的实测结果。三副本在同一主机上运行，未覆盖跨机房网络分区、整机掉电及外部服务的真实提交协议。
