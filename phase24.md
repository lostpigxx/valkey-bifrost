# P24 动态订阅与历史事件一致性

基线 `0c1899d`。发布事务决定原始投递责任，加入不自动补发旧事件，移除只停止接收新事件。数据集身份、接管代次、槽授权与订阅版本独立。控制写入仍沿用 P18/P19 的先登记与后查证协议。

## P24.0 直接替换固定成员表的负对照

执行 [python3 tests/p24_gap.py](tests/p24_gap.py) 在内存与切分 TiKV 上通过。两名订阅者只有一名入账时，按缩减名单汇总被拒绝。模拟可信写者在推进 DS18 的同一事务中覆盖 P21 的 done 和 op，独立历史仍指向原始成员表，重开流与确认均被拒绝，原事件未被错误标记为完成。

## P24.1 版本链、数据集身份和退出记录

[版本重建](clients/python/bifrost_versions.py) 按生产端控制库的实际提交顺序解析。每版保存序号、前一版的 40 字节标识、规范成员表及正文摘要。标识由大端 u64 序号和摘要组成。首版允许 1～128 人，此后每步只允许增加或移除一人。源与目标数据集永久不可复用。退出记录绑定被移除的那一版，重名必须先退出。

[python3 tests/p24_versions.py](tests/p24_versions.py) 通过。初版只依赖规范编码检查，翻转一个字节后仍可能得到另一份合法的新成员身份。增加正文摘要再逐字节破坏 756 个位置，全部拒绝。摘要用于损坏检查，授权仍依赖受信的原始记录、控制历史和原子头部。

## P24.2 发布时绑定成员版本与固定流切换

新流在 P20 保护前缀上登记。存量 P21 受保护流可在停写后原位启用首版，P21 完成记录沿用 B16。新发布使用 B24，在原完成记录中保存版本标识。源任务、业务变更、事件、操作、成员版本 CHECK 与 DS18 同一笔 APPLYV。两个事件仍恰好 12 键。切换时同时刷新旧成员 done 的 V1，拦截取完旧名单版本、尚未登记的旧请求。运维必须隔离未升级 SDK。

执行 [python3 tests/p24_publish.py --memory](tests/p24_publish.py) 通过，包含上述暂停窗口、切换后旧接口拒绝、双事件、超额、原始结果查询、丢回复、畸形编码和参数冲突。历史成员归属同时核对生产者的独立提交顺序及实际 B24 记录。

## P24.3 新订阅预登记与生产者原子激活

[python3 tests/p24_add.py --memory](tests/p24_add.py) 通过。先在全新订阅端写入 J24，永久绑定生产者与订阅者的数据集。此时为 joining，期间发布的事件不分给新订阅。随后才在生产源队列以旧头 V1 为条件，同事务创建版本完成记录、替换头并推进 DS18。生产者事务的提交是生效点。两个阶段都测试了提交后丢确认，按原 ID 查询、核对进度并结算。未激活时可在查证后显式沿用同一登记，竞争失败没有投递权限。

## P24.4 在线移除与旧版责任保留

[python3 tests/p24_remove.py --memory](tests/p24_remove.py) 通过。移除只改变生产者当前版本，不修改历史事件与订阅证据。原订阅处于 draining，其旧事件仍按发布时名单汇总。旧计划、重复移除、原数据集重新加入及移除最后一人均被拒绝。

## P24.5 排空退出、按事件领取与同名重入

[python3 tests/p24_lifetime.py --memory](tests/p24_lifetime.py) 通过。退出前扫描生产者独立历史，按订阅者完整身份推导应有的副本集合，逐笔核对投递、收件箱及独立历史。确认集合不全或存在额外事件均不能退出。退出保留原记录和回执。新身份不能使用旧租约、消费旧事件或继承旧余额。测试包含移除前已领取的事件、移除后产生的新事件、退出确认丢失、同名重入与各自领取。

## P24.6 历史事件逐成员对账与原名单汇总

[python3 tests/p24_aggregate.py --memory](tests/p24_aggregate.py) 通过。旧 P21 事件 A 已被一人消费。新加一人后发布 B，移除一人后发布 C。按 C、B、A 的顺序汇总，三个订阅的实际积分为 30、50、20。旧事件保持原 P21 副本与汇总身份。新事件的副本和汇总均绑定发布版本。汇总必须提供完整的原始数据集与成员身份。缺人、多报、重复、用当前成员替代原成员均拒绝。重复确认不增加任何端的历史。

## P24.7 兼容迁移与损坏隔离

[双集群演练和步骤](phase24-restore.md) 记录 P21 原始消费身份、分段归档、业务与控制独立恢复，包含已确认、部分投递、移除和 SQLite 提交后尚未确认的五笔订单。[python3 tests/p24_integrity.py --memory](tests/p24_integrity.py) 覆盖旧头、删除头、版本缺失、历史替换、合法但错误的发布版本，以及 P21 中已占用保留 ID 的待领和死信任务。

检查发现，仅凭头是否存在来判断已经升级，头丢失后旧接口可能重新接受写入。现在通过独立历史核对激活记录。旧接口还会在入队、领取等事务中检查头，防止占用未来版本的任务标识。动态发布重新核验历史后再准备提交。初测中更改历史 done 会触发底层 InvalidState 并阻止操作，现将成员记录损坏统一上报为 Isolated。补测旧接口和重复汇总通过。

## P24.8 并发、提交断点与只读故障诊断

[历史检查与多进程](phase24-concurrency.md) 覆盖 4,096 组发布和移除竞争，另有 16 个进程共享一个实际控制库。[客户端强杀与真实提交断点](phase24-faults.md) 核对 8 类事务在写入前后和三副本故障下的实际结果。

[P19 与 P21 诊断](tests/diagnostics.py) 在测试失败后输出阶段、原始异常、已知的请求 ID 和可查询的原始回复、观察端锁与提交计数。原始回执里的字节以十六进制输出。仅有读错误时未必存在请求 ID。P21 同时保留注入帧 ID 和恢复时可能出现的另一个未决 ID。节点累计计数无法归因到特定请求。诊断失败不会触发重试或覆盖原始异常。[python3 tests/p24_diagnostics.py](tests/p24_diagnostics.py) 用真实 Valkey 与断开的读端核验通过。

## 操作手册

### 启用条件

每条流都有独立的源、目标与控制历史。先按 [README](README.md#共享控制库与服务端写入隔离) 准备配置，用 `bifrost_admin.py CONFIG enroll` 分别建立生产者和每条订阅的 Control。源要求 P20 保护前缀，目标可用 P20 保护队列或 SQLite。不同工作节点的同一条流使用同一份可信控制历史，按 P19 流程接入。禁止直接写 TiKV、混用旧 SDK 或绕开授权手工构造事务。生产源保留原始任务及操作 ID 前缀 `b"\0p24:"`，以及逻辑键后缀 `head24`。

固定流仍可继续使用 P21。迁移时停止旧发布者和消费者，隔离未升级客户端，保存一致的业务备份、控制库和客户端日志。先查证并处置各端未决写入，再核对业务和控制历史。允许留有未投递事件、部分已消费事件和已确认事件。旧成员表及每个数据集身份必须完整匹配。已有的保留任务、死信、操作或证据冲突会阻止切换。原始 `{bfq:` 非保护队列不能直接启用。统一升级程序和工具后，仅对原 P21 受保护流执行以下操作。

```sh
python3 clients/python/bifrost_members.py producer.json upgrade stock.json points.json
python3 clients/python/bifrost_members.py producer.json roster
```

首版激活成功后，继续读取原来的 B16 记录及回执，新发布写 B24。P24 不改变物理导出 v9 格式。不能用旧 SDK 打开已经升级的流，不能通过删除头部或改回配置撤销迁移。新建流用 `enroll` 代替 `upgrade`，示例见 [README](README.md#动态订阅)。

### 变更和查询

[管理工具](clients/python/bifrost_members.py) 复用已有的 P18 或 P19 配置，目录与文件名相对于其所属配置解析。下表列出接在 `python3 clients/python/bifrost_members.py producer.json` 后的命令。

| 命令 | 语义 |
| --- | --- |
| `roster` | 当前版本、40 字节标识的十六进制和各成员名称、源及目标数据集 |
| `roster EVENT_HEX` | 原始事件发布时的版本和身份。EVENT_HEX 是完整二进制事件 ID 的十六进制 |
| `status MEMBER.json` | absent、joining、active、draining 或 exited 和具体身份 |
| `plan ACTION MEMBER.json` | 检查身份和拟变更的版本，输出批准摘要。ACTION 为 add、remove 或 exit |
| `apply ACTION MEMBER.json APPROVAL` | 在重新核对同一计划后执行。若身份、代次、成员状态或版本变化，重新检查后再规划 |

批准摘要用于绑定所检查的输入，不能代替访问授权。退出计划只预览变更，执行时仍须逐笔查证。订阅者仅在 active 时接收后续发布的事件。joining 已保留该数据集，与同一生产者绑定，尚未获准投递。若另一人先改变了名单，须查明实际结果并显式为当前版本重新规划。退出只在该身份承担的全部旧事件都有独立确认后才允许。其他订阅者可继续处理各自的任务，原生产者后续汇总仍需要退出成员的控制库、数据集和历史确认。禁止删除这些证据。

### Python 示例

在 `PYTHONPATH=clients/python` 环境，使用已启用的生产流以及一条新的订阅流。维护操作只由获授权的管理者执行。工作节点在配置变更后用 `Dynamic(p)` 重新获取当前发布句柄。

```python
from bifrost_admin import connect
from bifrost_dynamic import Dynamic

p, stock, points, notify = map(connect, (
    "producer.json", "stock.json", "points.json", "notify.json"))
stream = Dynamic(p)
stream = stream.add(notify)
subscriber = stream.subscribe(points)
for eid in subscriber.pending():
    print(eid.hex(), stream.version_of(eid), stream.roster(eid), subscriber.audit(eid))
stream = stream.remove(points)
```

新建任务沿用 [P21 的发布调用](phase21.md#使用示例)，`stream.complete` 在提交时选择版本，入队和领取均不决定最终名单。单事件最多两个业务动作，双事件不带其他业务动作。相同操作 ID 与相同完成参数可查回原记录，不能改绑当前成员表。投递和对账示例见 [三个版本逆序完成](tests/p24_aggregate.py)。为便于同名重入后的历史查证，应用须按完整数据集身份保存旧配置。仅凭成员名无法区分同名的两次加入。

成员对象提供 pending、claim、renew、nack、recover、process、deliver、resume、retire、attempt、audit 和 lookup。必须按原发布身份提交完整成员集合给 stream.report、audit、confirm 和 retire。候选扫描不保证顺序。旧版本未完成不阻止新版本汇总。续租、过期及尝试封存沿用 P17～P21 语义。[租约与封存测试](tests/p24_attempts.py) 包含从旧请求取回租约、移除后投递、汇总未决、换代与拒绝迟到帧。

### 断连或恢复

1. 停止受影响的流。记录原始请求 ID、操作阶段、控制末端和原始配置。若正在新增订阅，请同时检查生产者和新订阅的控制记录。
2. 用 [P19 管理命令](phase19.md#未决结果) 检查控制回执与业务端进度。只有已证实提交或条件失败才结算。MISSING、断连和 UNKNOWN 都不能单独证明失败。没有证据时保持隔离，不能自动重发或删除请求。
3. 重新打开原生产者，读取状态与事件历史版本。只有经过独立核对和必要的 P18 隔离换代后，才可授权下一步。若仍在 joining，使用同一身份重新规划。若为 draining，处理剩余旧事件后显式退出。
4. 冷恢复须覆盖所有相关流及其原始控制证据，包括已退出成员。使用 P22 的 SQLite 分段库时通过 `bifrost_archive.connect` 与上述 Python API 打开，或先恢复在线记录再用普通管理工具。恢复后应重新核对每一版事件及原始成员，见[恢复演练](phase24-restore.md)。
