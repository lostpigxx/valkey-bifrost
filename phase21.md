# P21 固定订阅集合与独立消费进度

同一笔完成事务发出一个或两个事件，所有登记的消费者各自领取、消费和确认。生产者和每个订阅者都用独立的 [P18 受保护投递流](phase18.md)，使用相同的 Control 接口。生产者目标保存全体订阅完成的汇总凭据。每个消费者有自己的源队列、目标、控制历史、租约、意图、封存记录和收件箱。任一订阅者失联或未决，其他订阅者仍能推进，生产者不能提前确认。

## P21.0 单消费者协议负对照

运行 [python3 tests/p21_gap.py](tests/p21_gap.py) 已通过。临时内存 Valkey 上，P17 的第一个消费者成功后，第二个消费者看不到待投事件，自己的收件箱仍为空。改用另一目标或消费者会被原路由约束拒绝。这是原协议的预期边界。P21 需要为各订阅分别保存进度。

## P21.1 固定订阅集合与可续接的登记

[Stream](clients/python/bifrost_subscriptions.py) 绑定生产者和每个消费者的路由、源与目标 dataset，消费者名称二进制安全、全体互异，排序后永久固定。登记先记录生产者计划，逐端建立并核对同一份成员表，最后才写生产者就绪凭据。各端使用受保护的完成记录，操作、结果和身份进度同事务加入。旧数据集、混用已有业务队列、重复身份和变更成员表均拒绝。

运行 [python3 tests/p21_stream.py --memory](tests/p21_stream.py) 通过。第一名消费者登记后丢回复，生产者仍不可用，只读查证后按同一计划续接。重复登记未改变控制历史。

## P21.2 发布事务与不可变成员表校验

生产者完成任务、业务变更、创建事件、检查成员表和更新代次标记共用同一条 APPLYV。预算为 `len(changes) + 2 * len(events) <= 4`，必须有一到两个事件，原业务记录编码和消费者意图的字节限制仍适用。源端预先校验下游最长身份与 35 字节汇总结果的空间，其他消费动作和结果由各消费者自行满足上限。

第一次测试将登记 op 键作为 CHECK 项，导致 P18 的完成证据读取到了 CHECK，触发 AttributeError。改为对同事务保存的永久 done 凭据执行 CHECK，保留唯一的 op 动作。[python3 tests/p21_publish.py --memory](tests/p21_publish.py) 和登记测试都已通过。覆盖满 12 键、超额拒绝、业务条件失败、二进制双事件、成功后丢回复、只读核实和参数冲突。

## P21.3 订阅独立领取、消费与封存

每名消费者有独立的事件副本。用登记摘要和原始事件 ID 派生稳定操作 ID，副本记录保留完整原始 ID、事件主题和正文。首次领取前按条件创建，与订阅身份同事务保存。事件副本及其目标收件箱、领取/续租/释放、消费意图、尝试封存与确认复用 P17～P18 协议。查询进度不创建副本。跨消费者租约误用会被拒绝。

[python3 tests/p21_independent.py --memory](tests/p21_independent.py) 已通过。一个消费者条件失败、未决或封存期间，另一消费者独立完成 SQLite 入账。覆盖拒绝串用句柄、续租、过期领取、丢失成功回复后取回有效租约、重复投递和双事件逆序消费。首轮测试夹具给双事件多带了一个动作，超额被拒，已按发布预算修正。

## P21.4 完整订阅确认与汇总回执

生产者必须提供完整成员集合。逐个核对真实目标收件箱、源端确认与独立历史，再将有序消费意图摘要作为生产者的目标凭据。核对前后控制末端必须一致。部分成员、重复成员、证据矛盾均无法授权汇总。已投但结果未知时保持 pending，只可查询、隔离和显式封存。全体已确认后仍可逐项对账。

[python3 tests/p21_aggregate.py --memory](tests/p21_aggregate.py) 通过。覆盖错误成员、汇总丢回复、只补确认、未发帧延迟至新代次、错误封存号、确认后删除目标回执。首轮在换代后错误地继续使用旧测试句柄，被正确拒绝。已保留旧句柄拒绝断言，再用新对象验证回执缺失阻止汇总。

## P21.5 保护队列、订阅接管与多进程争用

[代次与迁移](tests/p21_migration.py) 在 P20 服务端保护队列上执行，直接删除登记、状态或进度键均被拒绝。消费者 A 带未决入账换代时 B 照常消费；A 的迟到帧条件失败，拒绝旧句柄，显式封存后仅入账一次。恢复 B 的同名旧 SQLite 文件后，A 能继续消费，但汇总被拒绝。

[并发](tests/p21_race.py) 在领取和最终汇总分别启动 16 个真实进程。每个消费者仅一个租约胜出，两端各入账一次，汇总只有一个。P21.1～P21.5 首轮均在临时 Valkey 的内存与真实切分 TiKV 通过。内存用例连续第五次重复时，短连接耗尽本机回环端口导致建连失败。测试改为每个进程各持有独立连接，无写重试。连续五轮内存复测全部通过。

## P21.6 投递进程中断与独立恢复

[进程中断测试](tests/p21_crash.py) 在登记计划、消费者加入、就绪、发布、副本创建、消费、独立确认、SQLite 消费、汇总入账、最后确认这 10 个操作的提交前后分别强制终止子进程。重开控制库和客户端日志。已证实的提交只补后续步骤，未决保留隔离，必要时换代、显式封存旧尝试。另一消费者在故障订阅仍未结算时继续工作。内存 Valkey 的 20 个断点通过，最终积分保持 10 与 25，汇总均有完整凭据。

### 补测源端完成记录被替换

在普通队列中用直接写入替换一个合法编码的源完成记录，同时保持原标记和控制库不变。首轮发现，汇总前会发现差异，但订阅者在首次创建副本时仍可能采纳已替换的事件。修复后在读取原始发布和订阅副本时分别与独立历史比较，差异将阻止业务写入。[完整性测试](tests/p21_integrity.py) 在内存端确认替换发生在首次创建前、领取后均不会入账，恢复真实记录后只入账一次。生产环境仍须使用专属命名空间，建议使用 [P20](clients/python/bifrost_p20.py) 的受保护队列。

## P21.7 独立消费进度模型

[独立模型](tests/p21_model.py) 使用 21001～21004 四个固定种子，每个种子 512 步。逐步独立核对 Valkey 中的事件、租约、投递记录、CRC、收件箱、积分，以及目标 SQLite 的原始记录。11 种操作覆盖提前汇总、重领、续租、释放、未消费、只补确认、封存、完成及重复投递。临时内存后端 2,048 步通过。

## 使用示例

在专用本机 Valkey 上加载 P20 及以后的模块。以下脚本使用 P18 控制库，控制库、客户端日志与消费者 SQLite 均须独立持久化。示例仅用于测试，请勿在生产数据目录运行。生产者与两名订阅者分别使用一条全新且独占的流，均先调用 `Control.provision()`。生产端和消费者有独立的源、目标和原始请求日志。首次登记在停流状态下执行，生产环境只有在确认使用全新流时才能建库。不要把已有库缺失当作首次启用。

从仓库根目录执行。全部成功后可再次执行示例，输出相同，积分保持 10，邮件计数保持 1。

```sh
PYTHONPATH=clients/python python3 - <<'PY'
from pathlib import Path
from bifrost import Client
from bifrost_business import Adjust, Event
from bifrost_control import Control
from bifrost_p20 import ProtectedQueue
from bifrost_sqlite import SQLiteInbox
from bifrost_subscriptions import Stream

def open_flow(label):
    path = Path("demo21") / label
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    client = Client(path/"journal", port=16379)
    queue = ProtectedQueue(client, b"orders21-" + label.encode())
    inbox = SQLiteInbox(path/"target", label.encode())
    c = Control(path/"control", queue, inbox, source=b"store", consumer=label.encode())
    if not c.log.exists():
        c.provision()
    return c

p, a, b = map(open_flow, ("all", "points", "mail"))
stream = Stream.enroll(p, [a, b])
q, order = stream.queue, b"order-21"
if q.lookup(order) is None and q.enqueue(order, b"invoice"):
    h = q.claim(order, 60000)
    if h:
        stream.complete(h, operation_id=order, result=b"paid",
                        changes=[Adjust(b"orders", 1)], events=[Event(b"paid", order)])
eid = q.outbox.event_id(order, 0)
for c, amount in [(a, 10), (b, 1)]:
    sub = stream.subscribe(c)
    if sub.audit(eid) in ("unstarted", "new"):
        sub.deliver(eid, 60000, changes=[Adjust(b"count", amount)])
stream.confirm(eid, [a, b], 60000)
print(stream.audit(eid, [a, b]))
print(a.sites[1].inbox.value(b"count"), b.sites[1].inbox.value(b"count"))
PY
```

重开使用 `Stream(p)`，随后按需 `subscribe(c)`。同一批次的订阅集合不可变，禁止对同一专属流调用裸队列、手动 ACK 或不带订阅检查的 Relay 接口。P21 预留任务与业务 ID `b"\0p21:roster"` 和 `b"\0p21:ready"`，每名订阅者的源队列只接收由 SDK 创建的事件副本。每个消费者最多 9 个业务动作，结果连同事件、消费动作和身份必须能用 P17 Intent 编码。

## 查询、接管与边界

`stream.pending()` 枚举尚未汇总的事件。单个订阅用 `sub.pending()`、`sub.audit(eid)` 和 `sub.lookup(eid)`。枚举仅提供候选，检查和领取均在实际操作时再读取。按事件分别推进，没有全局有序偏移量。汇总前使用 `stream.report(eid, controls)` 核对全部原始成员，另用 `stream.audit(eid, controls)` 查看生产端。汇总凭据绑定成员集合、原始事件 ID 以及各成员的完整消费意图。成员移除、添加或改变源和目标都须新建独立流，先处理旧事件，禁止用修改配置的方式跳过历史成员。

| 订阅状态 | 正确操作 |
|---|---|
| unstarted | 已发布，尚未创建订阅副本。首次显式 claim 或 deliver 时有条件地物化 |
| new | 仅有永久副本。领取时仍须检查是否有活跃租约 |
| pending | 已登记尝试，尚无消费凭据。查询原结果，不能重发 |
| confirmable | 目标已提交。通过新租约调用 resume，只补该订阅的源端确认 |
| retired | 已明确封存特定旧尝试。仅在复核原意图后，显式开始同一意图的新尝试 |
| delivered | 已有订阅确认和目标回执。其他订阅者可能仍在处理 |

- `h = sub.claim(eid, ms)`，随后可调用 `sub.renew(h, ms)`、`sub.nack(h)` 或 `sub.process(h, changes=..., result=...)`。续租后必须使用新句柄。领取结果丢失，先按 [P18](phase18.md#恢复手册) 查明该流的控制状态，再用 `sub.recover(eid, ticket)` 取回仍有效的租约。
- 进程退出、断连、UNKNOWN、MISSING、控制库故障或目标收件箱暂未查到均不证明写入失败。暂停受影响流，按 P18/P19 逐端确认原请求。目标已入账的事件只可通过 `sub.resume(h)` 补确认。确认目标未回退并在原协议允许的条件下，使用 `sub.retire(h, sub.attempt(eid).nonce)` 显式封存旧尝试后，才可重新批准同一意图。
- `stream.confirm(eid, controls, ms)` 在成员集合不匹配或证据矛盾时拒绝，成员未全部完成或汇总仍未决时抛出 Pending。返回 False 表示此调用未领取到汇总租约，需要先读进度。若汇总尝试为 pending，先确认原始存储位置和独立历史完整，再显式调用 `stream.retire(eid, controls, stream.attempt(eid).nonce, ms)`。仅 retired 允许再次批准同一汇总。
- 一条流的换代只能隔离该流自己的旧命令。整组切换须停止所有写入、隔离旧实例、分别核对所有控制库和目标，按原流程换代后重新打开全部句柄。独立事务之间允许部分完成，无法承诺不同消费者同步生效或协议外的外部副作用只发生一次。

### 长流程的 Region 边界

第一次整套脚本在两个后端都跑完进度模型后，固定 Region 数量的断言失败。第二次在所有进程中断通过后，通用夹具中的同一断言失败。初始切分仍要求 PD 同时报告两侧完整路由与 Leader。运行期间 TiKV 可以继续自动切分。模型、通用夹具与提交矩阵改用项目现有的 [assert_boundary](tests/regions.py)，结束时报告实际边界，并要求元数据与业务数据之间的 02 分界仍在。业务状态验证保持不变。

### 租约到期与状态审计

第三轮进程中断用例中，before-ack 的等待条件重复调用跨端审计，某次双读之间租约正好过期，审计按预期以 ConditionFailed 拒绝不稳定结果。修正测试夹具为先取得稳定的副本 ID，再通过单次源端快照观察租约消失，最后执行完整审计。不改租约、确认或重试协议。

提交矩阵的预检还发现，登记凭据和事件副本都使用 done 键。现在根据固定长度的副本操作 ID 精确选择断点，并为每种操作断言完整事务宽度，避免把登记算作副本创建。修正后内存和切分 TiKV 共 40 次进程中断、两轮 16 进程竞争和 4,096 步独立模型通过。实测在保留 02 边界时，进程中断和模型的临时集群还能分别生成 04、01、02 范围内的额外切分。

### 同一锁批次里的遗留锁

第四轮在 `locked` 登记计划的故障恢复中，原命令没有提交证据。按预案冻结并换代后，新的登记写入返回 UNKNOWN。测试立即停止，未重发。单独重现同类 5 个 `locked` 场景时都通过。该计划的 7 个键归属一个槽，故障进程只遗留一个事务。[加锁路径](src/storage/collection.rs) 先分批取元数据条带、数据和版本，再取根锁。`locked` 断点在头部和回执加锁之前。其他用例分配不同槽，现场没有逐键 RPC 记录，无法证明此处是哪一次 RPC 或哪组锁耗尽期限。

另在 [锁回归](tests/locked.rs) 构造了可重复的同批次问题。修复前，6 个独立失联事务各持一把锁，另有一个带心跳的活事务，等待者用一次 `batch_get_for_update` 申请全部键。主动释放活锁后，连续两次超过原 5 秒期限。旧实现只在新建批次时检查已确认的回滚标记。同一批次可能遇到多个冲突，重新发起加锁 RPC 时继续逐次等待。

现将标记检查放在每次悲观加锁 RPC 之前。仍然要求服务端确认回滚且按键回滚成功，才对本事务后续加锁指定立即报告冲突。逐项核实事务状态，活锁退避、当前读、预写检查、请求期限和提交确认均保留。加锁阶段不重发应用命令。补充对照让同一失联事务持有 7 把锁，另一个有心跳的事务实际提交。等待者必须读到新值，或准确报告该键及该事务的起始和提交时间戳冲突。新事务再次锁后读取验证仅有该键更新。

`cargo clippy --locked --all-targets -- -D warnings` 和 `python3 tests/stack.py --split cargo test --locked --test locked -- --ignored` 通过，8 项锁回归全部成功。负对照与登记场景的失联事务数不同，单独验证这两类风险。
