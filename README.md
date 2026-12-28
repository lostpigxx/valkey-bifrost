# Valkey Bifrost

一个验证 Valkey 9.1 与 TiKV 存算分离的 Rust 模块。支持 String、Hash、Set、ZSet、List、请求结果查询、[同槽键空间操作](#同槽键空间操作)和[同槽 MGET/MSET](phase3.md#p34-同槽-mget-与-mset)。默认用 TiKV 悲观事务持久化数据，支持临时内存后端、可选的版本校验缓存和手动槽位交接。

**[阶段总结与待办](plan-p40-p44.md)** · 最近一次完整验收为 P3～P39 共 33 套。P40～P42 已有专项结果，P43 部分验证后暂停，P44 尚未运行。

**[项目架构与设计思想](architecture.md)** · [P44 灾难恢复与评审](phase44.md) · [P43 容量与回收](phase43.md) · [P42 请求证据](phase42.md) · [P41 审批交接](phase41.md) · [P40 在途事务](phase40.md) · [Phase 39 灾难恢复与评审](phase39.md) · [Phase 38 双集群分区](phase38.md) · [Phase 37 存储与时间故障](phase37.md) · [Phase 36 分片恢复](phase36.md) · [Phase 35 独立检查点](phase35.md) · [Phase 34 候选评审](phase34.md) · [Phase 33 分区](phase33.md) · [Phase 32 长期一致性](phase32.md) · [Phase 31 分批重建](phase31.md) · [Phase 30 封存前对账](phase30.md) · [Phase 29 组合验收](phase29.md) · [Phase 28 冷恢复](phase28.md) · [Phase 27 保留](phase27.md) · [Phase 26 补发](phase26.md) · [Phase 25 成员变更查证](phase25.md) · [Phase 24 动态订阅](phase24.md) · [Phase 23 系统故障验收](phase23.md) · [Phase 22 历史归档](phase22.md) · [Phase 21 多订阅](phase21.md) · [Phase 20 服务端隔离](phase20.md) · [Phase 19 共享控制库](phase19.md) · [Phase 18 恢复与接管](phase18.md) · [Phase 17 跨槽投递与收件箱](phase17.md) · [Phase 16 业务事务与发件箱](phase16.md) · [Phase 15 租约队列](phase15.md) · [Phase 14 Python 客户端](phase14.md) · [Phase 13 混合事务](phase13.md) · [Phase 12 条件续期](phase12.md) · [Phase 11 多类型快照](phase11.md) · [Phase 10 条件写](phase10.md) · [Phase 9 同槽键空间](phase9.md) · [Phase 8 列表与队列](phase8.md) · [Phase 7 有序集合](phase7.md) · [Phase 6 Set 与同槽事务](phase6.md) · [Phase 5 多类型与 Hash](phase5.md) · [Phase 4 故障与一致性](phase4.md) · [Phase 3 协议与验收](phase3.md) · [原型设计](design.md) · [初版架构蓝图](https://github.com/lostpigxx/valkey-bifrost/blob/978ac7183d8c7d7e4d0999c7369afaaf594e8d6c/design.md) · [可行性评审](feasibility.md)

**升级提示**  请先停流排空并备份完整 TiKV 数据，同时更新所有模块和 `bifrost-ctl`。首次成功写入或交接会按槽升级元数据。新版本可以读取旧数据，仅支持旧 24 字节槽根的版本会拒绝已升级的槽。Phase 2 与 Phase 3 使用相同的分区授权格式，旧模块不识别新命令和结果记录。从 Phase 4 及以前升级时确认 `04` 和 `05` 前缀空闲。Phase 6 复用 Phase 5 的集合布局，并新增 Set 标记、头部和转移结果。升级到 Phase 7 前还要确认 `06` 前缀空闲，用于有序集合的分数索引。升级到 Phase 8 前确认 `07` 前缀空闲，用于 List 元素。Phase 9 复用 01～07，新增整键回执和归档 v6，先统一升级模块和工具。Phase 10 需要独占 `08` 前缀保存本地键版本和恢复代次。Phase 12、13 沿用 v7 并引入新的条件动作，读写端需同时升级。Phase 16 新增 APPLYV、版本回执与归档 v8。排空旧租约并核对未决日志，更新全部模块、工具和 SDK。旧版无法识别新记录，禁止混用或直接降级，回退需要恢复一致备份并处理备份之后的写入。Phase 17 沿用 v8，更新模块和工具以启用残留悲观锁的恢复修复。投递前阅读[队列与目标的绑定要求](phase17.md#接入前)。

**P19～P23 升级**  先停流、留存一致备份、核对未决请求，再统一升级模块、维护工具与 SDK。为独立控制集群预留 `{bfc19:`，业务端预留 `{bfq20:`。旧队列保持原语义，只有显式新建的 P20 队列才受服务端标记约束。即使是只读或仅承担恢复的节点，也需要能识别 v9 的工具。不要用旧模块连接受保护的数据。

**P24 可选升级**  固定流继续用 P21。动态流要求 P20 保护的源队列，目标为受保护队列或 SQLite。先停写、对账、备份并统一升级所有 Python 客户端和管理工具，再启用新协议。不要在使用 B24 完成记录后降级。迁移要求见[动态订阅操作手册](phase24.md#操作手册)。

**P25～P29 升级**  先按 [P24](phase24.md#操作手册) 核对历史并升级客户端。启用管理操作 ID、R26 独立重建或旧端封存前先统一更新所有 Python 工具。继续使用原有 V9 和控制格式。审批依赖可信配置、独立保存的最新摘要和外部授权，不能靠旧客户端回退。

**P30～P34 升级**  存储和 V9 格式不变。统一更新 Python 客户端和运维工具。按 [P30](phase30.md) 停写、等待租约到期、隔离旧入口并核对 D30 审批。完整保留所有原始日志和原端可读性。新工具拒绝 D28，已经部分切换的旧部署不能中途更换协议。旧 R26 可继续，超过 128 个事件或需要按编码边界切批时用 [P31](phase31.md)。[候选评审](phase34.md) 记录上线条件和残余风险。

**P35～P36 升级**  独立控制集群先按 [P35](phase35.md) 登记唯一的恢复检查点库，并在外部保管每次更新的回执。共同回退、检查点缺失或原端封存无法证实时保持隔离。统一升级全部入口、维护工具和 SDK 后才能使用 [P36 分片恢复](phase36.md)。旧工具不识别部分导入标记，禁止连接恢复中的目标。

**P37～P39 升级**  先按[灾难恢复手册](phase39.md)核对停写、未决记录、独立回执和封存前提。使用 [SQLite 一致备份](phase37.md) 保留已提交的 WAL 数据。统一更新含 PD 选主修复的客户端。超时或多数丢失时先隔离，恢复连接后查原请求，禁止根据断连、UNKNOWN 或 MISSING 自动重发。

**P40～P44 升级**  按[现场交接手册](phase44.md)统一升级模块、管理工具和 SDK。原 W35 必须处于 open，先保全外部最新回执和每个发送流的原始请求。迁入同一独立登记域后，旧工具无法读取 W41。恢复期间用 `bifrost-ctl recovery-status PD` 查验存储标记，ready 后仍须整库比对、核验原端封存并完成全组换代。

## 快速运行

准备稳定版 Rust、C 编译器和 Valkey 9.1.x。项目内含 [Valkey 9.1.0 模块头文件与许可](vendor/valkey/README.md)和[带锁复用与提交计时扩展的 tikv-client 0.4.0](vendor/tikv-client/BIFROST.md)。在仓库根目录执行以下命令，使用单独的本地端口和内存后端。

```sh
cargo build --locked --release
case "$(uname -s)" in
  Darwin) export BIFROST_MODULE="$PWD/target/release/libbifrost.dylib" ;;
  Linux)  export BIFROST_MODULE="$PWD/target/release/libbifrost.so" ;;
esac

valkey-server --bind 127.0.0.1 --port 16379 --io-threads 4 \
  --save "" --appendonly no --loadmodule "$BIFROST_MODULE" backend=memory
```

在另一个终端运行以下示例。预期依次得到 OK、42、字符串 42、1 和空回复。

```sh
valkey-cli -p 16379 BR.SET 'player:{42}:gold' 40 EX 60
valkey-cli -p 16379 BR.INCRBY 'player:{42}:gold' 2
valkey-cli -p 16379 BR.GET 'player:{42}:gold'
valkey-cli -p 16379 BR.DEL 'player:{42}:gold'
valkey-cli -p 16379 BR.GET 'player:{42}:gold'
valkey-cli -p 16379 INFO bifrost
```

内存后端在卸载或进程退出后丢失全部数据。要验证持久化，请先停止上面的测试进程，使用专供本项目的 TiKV 测试集群。不要把示例指向现有业务库。以下例子假设 PD 在本机 2379 端口。

```sh
valkey-server --bind 127.0.0.1 --port 16379 --io-threads 4 \
  --save "" --appendonly no --loadmodule "$BIFROST_MODULE" \
  backend=tikv pd_endpoints=127.0.0.1:2379 owner=1 epoch=1
```

连接在第一次请求时建立。可先执行 `BR.SET demo 42`，仅重启 Valkey，再用 `BR.GET demo` 验证。原生 GET、FLUSHDB 和 RDB 不管理这些记录。TiKV 不可用时请求失败，不会切换到内存。当前测试使用本机明文 PD/TiKV 连接。

## 版本化读与条件事务

在 DB 0 的空测试键上执行，第二笔使用旧令牌的写入返回 0。令牌按完整二进制键绑定，同值重写也会更新版本。

```sh
k='{demo}stock'
valkey-cli -p 16379 BR.SET "$k" 10
v=$(valkey-cli -p 16379 --raw BR.GETV "$k" | tail -1)
id="$(( ($(date +%s) + 300) * 1000 )):$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
valkey-cli -p 16379 BR.CAS "$k" "$v" 9 KEEPTTL ID "$id"
valkey-cli -p 16379 BR.CASDEL "$k" "$v"
valkey-cli -p 16379 BR.RESULT "$k" "$id" WITHSTATUS
```

示例按行提取令牌只适用于这里的简单值。应用请读取 RESP 数组。见[完整命令](phase10.md)，包括整键版本、Hash、同槽快照与 MCAS 的只读条件。冲突可重新读取、计算并使用新 ID。断连或 UNKNOWN 时用原始首键和 ID 查结果。MISSING、过期及授权失败均无法证明写入失败，禁止盲目重放。恢复或交接后请重新读取令牌，已提交的回执按原 ID 查询。

需原子更新多个不同类型的键时，见 [APPLY 的语法与限制](phase13.md)。[Python 示例](phase14.md)会先把请求 ID 写入本地日志，调用进程崩溃后只查结果。[任务队列](phase15.md)演示用条件写领取、续期、确认、转死信和重投，业务侧需要自行处理重复投递。

## 同槽订单处理

[Python 业务接口](phase16.md) 支持用一次 `queue.complete` 调用同时更新订单、扣减库存、增加积分、确认任务、写入永久业务记录并发布事件。订单操作 ID 独立于限时请求 ID。相同业务意图可以查询原结果，参数变化会被拒绝。向外部系统发送事件时，按完整事件 ID 去重。

在本地已经加载模块的测试实例上执行以下示例。示例使用专用的空队列和本地日志。首次执行后库存为 1，积分为 100，通知数为 1。重复执行查询完成记录。

```sh
PYTHONPATH=clients/python python3 - <<'PY'
from bifrost import Client
from bifrost_queue import Queue
from bifrost_business import Adjust, Event, SetValue

client = Client("orders.sqlite", port=16379)
q = Queue(client, b"p16-demo")
job, op = b"order-10086", b"payment-10086"
if client.pending():
    raise SystemExit("先对账未决请求，禁止自动重发")
if q.lookup(op) is None and q.enqueue(job, b"order"):
    stock = q.business_key(b"stock")
    value, version = client.read("BR.GETV", stock)
    if value is None:
        client.write("BR.CAS", stock, version, 2)
    lease = q.claim(job, 60000)
    if lease is not None:
        q.complete(lease, operation_id=op, result=b"ok",
                   changes=[SetValue(job, b"paid", None),
                            Adjust(b"stock", -1, minimum=0), Adjust(b"points", 100)],
                   events=[Event(b"order.paid", job)])
for event_id in q.outbox.pending():
    delivery = q.outbox.claim(event_id, 60000)
    if delivery is not None:
        q.outbox.ack(delivery, changes=[Adjust(b"notified", 1)])
print(q.audit(op))
for key in (b"stock", b"points", b"notified"):
    print(key, client.read("BR.GETV", q.business_key(key))[0])
PY
```

示例的通知计数和发件箱确认属于同一笔同槽消费事务。真实网络发送可能重复。写入未确认时用 `client.reconcile()` 对账，只有明确掌握业务事实后再决定下一步。

## 跨槽订单与积分

[P17](phase17.md) 把订单和积分放到不同槽。使用两个独立客户端，源端领取并登记投递意图，目标端一次事务写入积分与收件箱，源端核实目标记录后确认事件。两次提交之间允许看到积分已入账、事件仍未确认。

示例用于本机空测试队列，Python 3.10+。可重复执行，预期只出现一条已确认的事件，积分保持 10。使用真实 Cluster 时给两个客户端分别指定对应主节点。为每个逻辑数据库保留独立的客户端日志。

```sh
PYTHONPATH=clients/python python3 - <<'PY'
from bifrost import Client
from bifrost_queue import Queue
from bifrost_business import Adjust, Event
from bifrost_inbox import Inbox
from bifrost_relay import Worker

orders = Queue(Client("p17-source.sqlite", port=16379), b"orders")
points = Queue(Client("p17-target.sqlite", port=16379), b"points")
relay = Worker(orders, Inbox(points), source=b"store", consumer=b"credit")
job = b"order-17"
if orders.client.pending() or points.client.pending():
    raise SystemExit("请先核对两个日志中的未决请求")
if orders.lookup(job) is None and orders.enqueue(job, b"invoice"):
    task = orders.claim(job, 60000)
    if task is not None:
        orders.complete(task, operation_id=job, result=b"paid",
                        changes=[Adjust(b"orders", 1)], events=[Event(b"paid", job)])
eid = orders.outbox.event_id(job, 0)
if relay.audit(eid) == "new":
    relay.deliver(eid, 60000, changes=[Adjust(b"score", 10)], result=b"credited")
print(relay.audit(eid))
print(points.client.read("BR.GETV", points.business_key(b"score"))[0])
PY
```

接管在途事件时使用 [恢复流程](phase17.md#投递与恢复)。`UNKNOWN`、断连和 `MISSING` 均不能证明失败。保持来源、消费者、目标和队列名称稳定，禁止在同一条流混用手动 ACK 和 Worker。使用 [SQLiteInbox](clients/python/bifrost_sqlite.py) 时积分和去重记录同写外部 SQLite，源端仍独立确认。

## 受保护的投递与接管

[P18](phase18.md) 适用于两个专属的空命名空间。启用前重新构建并统一更新模块、`bifrost-ctl` 和客户端，以包含连续遗留锁的恢复修复。每次写入都会把身份和进度标记放在业务事务内。另用一个独立的本机 SQLite 控制库记录准备、结果和切换步骤。普通重启保持代次，回退、未决写入和目标错接会阻止继续派发。保留原 P17 接口及服务端 v8 格式。P18 源端最多 `len(changes)+2*len(events)<=5`，目标端最多 9 个业务键。

示例使用本机 16379 端口、两个新队列和独立的客户端日志。将以下 JSON 保存到空目录下的 `flow.json`。应用名均为十六进制字节串，文件路径相对配置文件解析。生产环境必须单独保管控制库，不能与任一业务库一起恢复到旧时间点。

```json
{
  "control": "authority.sqlite",
  "origin": "73746f7265",
  "consumer": "637265646974",
  "source": {"port": 16379, "name": "6f72646572733138", "journal": "source.sqlite"},
  "target": {"port": 16379, "name": "706f696e74733138", "journal": "target.sqlite"}
}
```

从仓库根目录执行，按实际位置填写配置路径。首次登记只执行一次。

```sh
python3 clients/python/bifrost_admin.py flow.json enroll
python3 clients/python/bifrost_admin.py flow.json status
PYTHONPATH=clients/python python3 - <<'PY'
from bifrost_admin import connect
from bifrost_guard import Relay
from bifrost_business import Adjust, Event

w = Relay(connect("flow.json"))
q, job = w.queue, b"order-18"
if q.lookup(job) is None and q.enqueue(job, b"invoice"):
    lease = q.claim(job, 60000)
    if lease:
        q.complete(lease, operation_id=job, result=b"paid",
                   changes=[Adjust(b"orders", 1)], events=[Event(b"paid", job)])
eid = w.box.event_id(job, 0)
if w.audit(eid) == "new":
    w.deliver(eid, 60000, changes=[Adjust(b"score", 10)], result=b"credited")
print(w.audit(eid))
PY
python3 clients/python/bifrost_admin.py flow.json audit
```

重复运行 Python 段应显示 `delivered`，积分保持 10。SQLite 目标可以用 `{"sqlite":"consumer.sqlite","name":"706f696e74733138"}` 替换整个 target 配置，须在登记前决定。所有生产和投递操作均通过同一控制库及 Relay 创建的队列完成。禁止混用未受保护客户端。遇到未决、证据缺口或切换实例，按 [恢复手册](phase18.md#恢复手册) 先停流并查询。

## 共享控制库与服务端写入隔离

以下配置用于新建流。业务端示例端口为 16379。控制端示例端口为 17379，须连接**另一套独立 PD/TiKV**。使用统一升级后的模块与工具。仅在新流中启用 `protected`，须先确认历史键未占用 `{bfq20:` 前缀。P20 的受保护数据要求 v9 归档读取器。

```json
{
  "control": {"backend":"tikv","port":17379,"name":"6f7264657273","journal":"ctl.sqlite","location":"REPLACE_WITH_PIN"},
  "origin":"73746f7265",
  "consumer":"637265646974",
  "source":{"port":16379,"name":"6f72646572733139","journal":"src.sqlite","protected":true},
  "target":{"port":16379,"name":"706f696e74733139","journal":"dst.sqlite","protected":true}
}
```

在可信配置中固定集群和恢复标识。首次配置用下列命令读取，核实身份后将输出替换上面的占位符，保存为 `flow.json`。不要在每次重启或读失败时重新探测和改写绑定。

```sh
python3 clients/python/bifrost_authority.py 127.0.0.1 17379 6f7264657273
```

在停流的空命名空间仅执行一次 `python3 clients/python/bifrost_admin.py flow.json enroll`。其他工作节点使用同一可信绑定和各自独立的本机请求日志，执行 `python3 clients/python/bifrost_admin.py flow.json attach`。它只初始化本地日志并检查远端是否可用。之后可以使用上一节的 Python 示例。SQLite 业务目标须使用同一真实文件，无法跨主机单独复制后继续写。

| 目的 | 说明 |
|---|---|
| 迁移或查询不确定结果 | [P19 运行手册](phase19.md#运行手册) |
| 拒绝绕开队列标记的旧命令 | [P20 服务端规则](phase20.md) |
| 为多个订阅者维护独立确认 | [P21 示例](phase21.md#使用示例) |
| 回收 SQLite 在线历史并校验归档 | [P22 操作手册](phase22.md#操作手册) |
| 重现各阶段组合故障 | [P23 系统验收](phase23.md) |
| 新增、移除订阅者并逐事件核对责任 | [P24 动态订阅](phase24.md) |
| 按操作 ID 登记、查证、继续成员变更 | [P25 管理工具](phase25.md#p257-成员管理审批和只读查证命令) |
| 按发布记录补发、按原入账顺序重建到新流 | [P26 重建](phase26.md) |
| 保留外部备份引用、回收可验证的冗余段 | [P27 保留策略](phase27.md) |
| 封存原部署、恢复一组生产和订阅数据集 | [P28 冷恢复](phase28.md) |
| 重现管理、投递、归档与重建的交叠故障 | [P29 组合验收](phase29.md) |
| 比较冻结的新旧业务、核验切换进度 | [P30 封存前对账](phase30.md) |
| 分批登记、接续及重建长历史 | [P31 重建工具](phase31.md) |
| 重现单一数据集跨多次迁移与恢复 | [P32 长生命周期](phase32.md) |
| 复现多数丢失、控制端失联及迟到帧 | [P33 分区演练](phase33.md) |
| 检查旧 R26 和 D28 的兼容边界 | [P34 候选评审](phase34.md) |
| 核对最新回执、唯一审批及仅更换控制集群 | [P35 独立检查点](phase35.md) |
| 大于单文件限制的备份、恢复和接续 | [P36 分片全量](phase36.md) |
| 保留 WAL、处理存储故障和时间偏差 | [P37 持久化](phase37.md) |
| 查证分区中的原请求、PD 选主与旧写者 | [P38 双集群故障](phase38.md) |
| 升级、整套介质更换、分区接管与共同回退 | [P39 恢复手册与候选评审](phase39.md) |
| 查恢复代次和部分导入进度 | [P40 在途事务](phase40.md) |
| 登记唯一审批、查证中断决定 | [P41 登记和交接](phase41.md) |
| 对照未决 ID、回执和未发送证明 | [P42 请求清单](phase42.md) |
| 规划容量、重建及安全回收 | [P43 长历史](phase43.md) |
| 三轮连续恢复和候选评审 | [P44 现场手册](phase44.md) |

### 动态订阅

一条生产流和每个订阅者各用一份独立配置，先按上文创建各自的受保护数据集。以下是新建流的例子。已有 P21 固定流按[迁移步骤](phase24.md#操作手册)切换。

```sh
python3 clients/python/bifrost_members.py producer.json enroll stock.json points.json
python3 clients/python/bifrost_members.py producer.json roster
python3 clients/python/bifrost_members.py producer.json plan add notify.json
python3 clients/python/bifrost_members.py producer.json apply add notify.json "$APPROVAL"
python3 clients/python/bifrost_members.py producer.json roster "$EVENT_HEX"
```

核实 plan 输出的身份与版本后，把其中的 approval 赋给 `APPROVAL`。加入仅影响生效后发布的事件。移除用 `remove`，停止分配新事件后，须按旧名单处理完历史投递才可用 `exit`。退出后保留原始凭据和控制库供对账。相同名称再次加入要用新的数据集。

同一成员要支持按 ID 查证时，改用下列 P25 命令。先复核 plan 中的管理动作和两端身份，再把批准摘要存入 REGISTER。注册后再次查证，只有当前结果为 ready、复核通过且没有原始未决请求时才能使用对应的 CONTINUE。两项审批不能互换。

```bash
ops=clients/python/bifrost_ops.py
python3 "$ops" producer.json plan notify.json 00ff add
python3 "$ops" producer.json register notify.json 00ff add --approval "$REGISTER"
python3 "$ops" producer.json operation notify.json 00ff
python3 "$ops" producer.json recover notify.json 00ff --approval "$CONTINUE"
python3 "$ops" producer.json check --all stock.json points.json notify.json
```

原 P24 流可继续运行。新成员需要历史数据时用独立空流执行 [补发或重建](phase26.md)，原发布责任不变。退出过的配置必须随恢复材料一起保留。

## 同槽键空间操作

以下示例使用独立测试槽中的新键。复制会保留原列表，重命名后用**原始源键**查询结果。在空槽中应依次得到 2、1、OK、带 OK 的 COMMITTED、2 和包含两个列表名的扫描结果。

```sh
src='{demo}jobs'
copy='{demo}backup'
dst='{demo}ready'
id="$(( ($(date +%s) + 300) * 1000 )):$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
valkey-cli -p 16379 BR.RPUSH "$src" task1 task2
valkey-cli -p 16379 BR.COPY "$src" "$copy"
valkey-cli -p 16379 BR.RENAME "$src" "$dst" ID "$id"
valkey-cli -p 16379 BR.RESULT "$src" "$id" WITHSTATUS
valkey-cli -p 16379 BR.EXISTS "$src" "$copy" "$dst"
valkey-cli -p 16379 BR.SLOTSCAN "$src" 0 MATCH '{demo}*' TYPE list COUNT 20
```

| 命令 | 行为 |
|---|---|
| `BR.EXISTS key [key ...]` | 同一快照计数，重复参数重复计数 |
| `BR.DEL key [key ...]` | 同一事务删除有效键，重复键只计一次 |
| `BR.MSETNX key value [key value ...]` | 仅当全部键缺失或已过期时写入并返回 1，否则返回 0。重复键取最后一个值 |
| `BR.RENAME source dest [ID id]` | 覆盖目标，删除源并返回 OK。源缺失时报错，已有源与目标同名则直接返回 OK |
| `BR.RENAMENX source dest [ID id]` | 源缺失时报错，目标存在返回 0，成功返回 1 |
| `BR.COPY source dest [REPLACE] [ID id]` | 复制独立副本返回 1。源缺失或未指定 REPLACE 且目标存在返回 0。同名时报错 |
| `BR.DELID id key [key ...]`、`BR.MSETNXID id key value [key value ...]` | 带回执的删除、条件写入。ID 在第一个键之前，所有键和值仍可为任意二进制 |

仅支持 DB 0 和同槽，跨槽返回 CROSSSLOT。批量命令最多 16 个键或键值对，MSETNX 的值合计最多 4 MiB，单值最多 1 MiB。整键移动和复制保留源的绝对过期时刻，并替换目标原有类型及期限。整键事务计划中编码后的变更键和值合计最多 6 MiB，计入目标的每个物理键、索引和新回执。超限整笔拒绝。长键的集合或携带大值的 MSETNXID 可能先达到这个限制。

**恢复结果**。ID 沿用 `deadline_ms:nonce`，最长 24 小时。使用 `BR.RESULT 原始首键 id WITHSTATUS` 查询，移动和复制使用原始源键。历史回执不随数据移动、复制、覆盖、过期或删除。普通命令不带回执，禁止在断连或 UNKNOWN 后盲目重放。MISSING 仍有可能在途，有效期内仅能用原命令、原参数顺序及原 ID 恢复。条件返回 0 也会保存。IDEXPIRED 需业务对账。

**按槽遍历**。使用 `BR.SLOTSCAN routekey cursor [MATCH pattern] [COUNT n] [TYPE string|hash|set|zset|list]`。路由键无需存在，扫描范围为整个槽，可能含其他标签。该命令要求账号能读全部键名。MATCH 按二进制匹配，模式最多 1024 字节。COUNT 正整数，默认 10，每次最多检查 64 个候选。返回 `[下个游标, 键名数组]`。从 0 开始，原样传递游标，空页仍须继续，直到返回 0。

每页使用独立快照，按原始键的字节顺序前进。静态数据不重不漏。翻页时写入已扫描区间的键不会补发，未扫描区间的增删和过期可影响后页。保持槽号、MATCH 和 TYPE 不变，COUNT 可调整。收到 FENCED 应核实路由及授权，交接后或收到 STALECURSOR 从 0 重新开始。需要全库一致快照时用下方导出工具。

## 单键 String

[完整参数和边界](phase3.md#p33-单键-string) 涵盖条件 SET、毫秒 TTL、GETEX、GETDEL、EXISTS、INCR 和 DECR。例如

```sh
valkey-cli -p 16379 BR.SET '{demo}item' 5 NX PX 60000
valkey-cli -p 16379 BR.INCR '{demo}item'
valkey-cli -p 16379 BR.PTTL '{demo}item'
valkey-cli -p 16379 BR.GETEX '{demo}item' PERSIST
valkey-cli -p 16379 BR.GETDEL '{demo}item'
```

## Hash 与类型

`BR.TYPE key` 返回 none、string、hash、set、zset 或 list。以下示例在新键上写入两个字段，递增后用同一个请求 ID 查询原结果，两次都应得到 42。

```sh
key='player:{42}:profile'
id="$(( ($(date +%s) + 300) * 1000 )):$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
valkey-cli -p 16379 BR.HSET "$key" name Ada gold 40
valkey-cli -p 16379 BR.TYPE "$key"
valkey-cli -p 16379 BR.HINCRBY "$key" gold 2 ID "$id"
valkey-cli -p 16379 BR.RESULT "$key" "$id"
valkey-cli -p 16379 BR.HMGET "$key" gold name missing
valkey-cli -p 16379 BR.HSCAN "$key" 0 MATCH 'g*' COUNT 10
```

- 字段支持二进制和空串。单个 Hash 最多 1024 个字段，字段名最长 1024 字节，单值最大 1 MiB，全部字段名和值合计最多 4 MiB。HSET 单次最多 16 对，HMGET 和 HDEL 最多 16 个字段。另有 `BR.HGET`、`BR.HSETNX`、`BR.HEXISTS`、`BR.HLEN`、`BR.HSTRLEN`、`BR.HGETALL`、`BR.HKEYS`、`BR.HVALS`。
- HSCAN 可加 NOVALUES。游标按原字符串传回，返回 0 才结束。遇到 STALECURSOR 从 0 重新扫描。空页也可能带后续游标。
- TTL 和 DEL 作用于整键。删除最后一个字段会删除整个 Hash。SET、MSET 可以覆盖 Hash，MGET 遇到 Hash 返回空项。其他类型不匹配的取值和字段操作返回 WRONGTYPE。
- HINCRBY 与 INCRBY 共用同键 ID 空间。ID 最多有效 24 小时。UNKNOWN 或断连后先查 BR.RESULT，空回复不能证明失败。有效期内只能以同一命令、键、字段、增量和原 ID 恢复请求，过期后需对账。详见 [Hash 验收记录](phase5.md)。

## Set 与同槽集合运算

以下示例使用全新的一组同槽键。把 player1 从等待集合移入就绪集合，移动与结果查询均返回 1。两个集合的交集大小应为 0，合并后共有 3 个成员。

```sh
src='{game}:waiting'
dst='{game}:ready'
id="$(( ($(date +%s) + 300) * 1000 )):$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
valkey-cli -p 16379 BR.SADD "$src" player1 player2
valkey-cli -p 16379 BR.SADD "$dst" player3
valkey-cli -p 16379 BR.SMOVE "$src" "$dst" player1 ID "$id"
valkey-cli -p 16379 BR.RESULT "$src" "$id"
valkey-cli -p 16379 BR.SINTERCARD 2 "$src" "$dst"
valkey-cli -p 16379 BR.SUNIONSTORE '{game}:all' "$src" "$dst"
valkey-cli -p 16379 BR.SSCAN '{game}:all' 0 MATCH 'player*' COUNT 10
```

| 命令 | 行为 |
| --- | --- |
| `BR.SADD`、`BR.SREM` | 每次 1～16 个成员，返回实际新增或删除的数量。删除最后一个成员会删除键 |
| `BR.SCARD`、`BR.SISMEMBER`、`BR.SMISMEMBER` | 成员总数、单项存在性、按输入顺序返回 1～16 项存在性 |
| `BR.SMEMBERS`、`BR.SSCAN` | 完整枚举或分页。SSCAN 支持 MATCH 和 COUNT，沿用 HSCAN 的游标规则 |
| `BR.SUNION`、`BR.SINTER`、`BR.SDIFF` | 在一个快照计算 1～16 个同槽集合的并、交、差 |
| `BR.SINTERCARD numkeys key ... [LIMIT n]` | 计算交集大小，正数 n 限制返回值，0 表示不限制 |
| `BR.SMOVE source destination member [ID deadline_ms:nonce]` | 同槽原子转移，源键有成员返回 1，否则返回 0。已有键保留各自 TTL |
| `BR.SUNIONSTORE`、`BR.SINTERSTORE`、`BR.SDIFFSTORE` | 目标键在前，后接 1～16 个同槽源键，目标可与源重叠。清除目标 TTL，空结果删除目标 |

每个 Set 最多 1024 个成员，成员最长 1024 字节，允许二进制和空串。STORE 超限或类型校验失败会保留原目标。TTL 作用于整键。SET 和 MSET 可覆盖集合。MGET 遇到集合返回空项。

**转移确认丢失时**，先用 `BR.RESULT source id` 查询。首次返回的 0 和 1 都会保存。空回复不能证明写入失败。有效期内只能用原命令、原参数和原 ID 恢复请求。ID 与源键上的递增操作共用，最长有效期 24 小时。其他 Set 写入未提供请求 ID，断连或 UNKNOWN 后须对账。详见 [Set 设计与验收](phase6.md)。

## ZSet 有序集合

在新键上创建两项，给 alice 增加 0.5 分。查询回执应得到 2，倒序同分时 bob 排在 alice 前面。

```sh
key='{demo}scores'
id=$(python3 -c 'import time, uuid; print(str(time.time_ns()//1000000+600000)+":"+uuid.uuid4().hex)')
valkey-cli -p 16379 BR.ZADD "$key" 1.5 alice 2 bob
valkey-cli -p 16379 BR.ZINCRBY "$key" 0.5 alice ID "$id"
valkey-cli -p 16379 BR.RESULT "$key" "$id"
valkey-cli -p 16379 BR.ZRANGE "$key" 0 -1 REV WITHSCORES
valkey-cli -p 16379 BR.ZUNIONSTORE '{demo}copy' 1 "$key" WEIGHTS 2
```

| 命令 | 语义 |
| --- | --- |
| `BR.ZADD key [NX\|XX] [GT\|LT] [CH] [INCR] score member ...` | 1～16 对，重复成员依次处理。默认返回新增数，CH 返回变化次数。NX 与 GT/LT 冲突。INCR 只允许一对，条件不满足返回空 |
| `BR.ZREM`、`BR.ZCARD`、`BR.ZSCORE`、`BR.ZMSCORE` | 删除、计数、查分。删除和批量查分接受 1～16 个成员，查分保留顺序和空项 |
| `BR.ZINCRBY key delta member [ID deadline_ms:nonce]` | 返回新分数。指定 ID 时与业务变更同事务保存结果 |
| `BR.ZRANGE key start stop [BYSCORE\|BYLEX] [REV] [LIMIT offset count] [WITHSCORES]` | 默认按包含两端的排名，支持负下标。按分数或字典序可分页，REV 交换上下界。BYLEX 用于同分成员，不与 WITHSCORES 同用 |
| `BR.ZRANK`、`BR.ZREVRANK`、`BR.ZCOUNT` | 正反排名从 0 开始，可加 WITHSCORE。ZCOUNT 按分数端点计数，左括号表示排除该端点 |
| `BR.ZSCAN key cursor [MATCH pattern] [COUNT n]` | 成员字节序分页，返回交替的成员与分数字符串，收到 STALECURSOR 从 0 重新遍历 |
| `BR.ZREMRANGEBYRANK`、`BR.ZREMRANGEBYSCORE` | 按排名或分数原子删除。最后一项删除时键消失 |
| `BR.ZUNION`、`BR.ZINTER`、`BR.ZDIFF` | 后接 numkeys 和 1～16 个同槽源键，可加 WITHSCORES。并集和交集支持 WEIGHTS 及 AGGREGATE SUM/MIN/MAX |
| `BR.ZINTERCARD numkeys key ... [LIMIT n]` | 交集大小，正数 n 限制返回值 |
| `BR.ZUNIONSTORE`、`BR.ZINTERSTORE`、`BR.ZDIFFSTORE` | 在 numkeys 前指定同槽目标，省略 WITHSCORES。允许重叠，替换清 TTL，空结果删除目标 |

每个 ZSet 最多 1024 个二进制成员，单项最多 1024 字节。分数使用双精度，接受显式正负无穷，拒绝 NaN。相同分数按成员字节排序。单键更新保留整键 TTL。集合运算允许 Set 输入，分数按 1 处理。跨槽或超限写入拒绝整个操作。

**确认丢失时**，可对带 ID 的 ZINCRBY 用 `BR.RESULT key id` 查询。ID 与该键的整数递增、Hash 递增和 SMOVE 共用，最长 24 小时。相同成员和等值增量可以用原 ID 恢复，参数不一致返回 IDCONFLICT。空结果、断连或 UNKNOWN 均不能证明失败。ID 过期后须对账。ZADD INCR 等无 ID 的写入也须对账，不可盲重放。

## List 列表与队列

下面的示例使用两个新的同槽键。一次入队三个任务，领取 task1，查询原结果并核对两个队列。用原 ID 再次执行同一条领取命令，只会返回第一次领到的 task1。

```sh
pending='{job}pending'
processing='{job}processing'
rid=$(python3 -c 'import time, uuid; print(str(time.time_ns()//1000000+600000)+":"+uuid.uuid4().hex)')
valkey-cli -p 16379 BR.RPUSHID "$pending" "$rid-in" task1 task2 task3
valkey-cli -p 16379 BR.LMOVE "$pending" "$processing" LEFT RIGHT ID "$rid"
valkey-cli -p 16379 BR.RESULT "$pending" "$rid" WITHSTATUS
valkey-cli -p 16379 BR.LMOVE "$pending" "$processing" LEFT RIGHT ID "$rid"
valkey-cli -p 16379 BR.LRANGE "$pending" 0 -1
valkey-cli -p 16379 BR.LRANGE "$processing" 0 -1
```

| 命令 | 语义 |
| --- | --- |
| `BR.LPUSH`、`BR.RPUSH`、`BR.LPUSHX`、`BR.RPUSHX` | 每次按参数顺序从指定端插入 1～16 项，返回新长度。LPUSH 后最后一个参数在最左端。带 X 的命令只修改已存在的列表 |
| `BR.LLEN key`、`BR.LINDEX key index`、`BR.LRANGE key start stop` | 查询长度、单项或包含两端的区间。位置从 0 开始，-1 表示末尾 |
| `BR.LPOP key [count] [ID id]`、`BR.RPOP key [count] [ID id]` | 单项返回原值，指定 count 时按弹出顺序返回数组。缺失键返回空值，已有列表 count 为 0 时返回空数组 |
| `BR.LSET key index value`、`BR.LTRIM key start stop` | 替换存在的位置或只保留指定区间 |
| `BR.LREM key count value`、`BR.LINSERT key BEFORE\|AFTER pivot value` | 正数从左删，负数从右删，0 删全部匹配项。插入以第一个匹配项为准 |
| `BR.LPOS key value [RANK n] [COUNT n] [MAXLEN n]` | RANK 从 1 开始，负数从右数。COUNT 0 返回所有匹配位置，MAXLEN 0 不限制扫描长度 |
| `BR.LMOVE source dest LEFT\|RIGHT LEFT\|RIGHT [ID id]`、`BR.RPOPLPUSH source dest [ID id]` | 在同一事务从源弹出并插入目标。后者固定从右到左。允许同键旋转，拒绝跨槽 |

一个列表最多 1024 项，每项最长 1024 字节。二进制、空值和重复值均保留。已有键保留各自 TTL，新建目标无 TTL，删空即删除键。目标类型不符或容量不足时不会先移除源元素。需要识别独立任务时，请给每个任务分配唯一值。此示例不包含消费者崩溃后的自动重新投递。

**入队需要回执时**使用 `BR.LPUSHID key id value ...`、`BR.RPUSHID`、`BR.LPUSHXID` 或 `BR.RPUSHXID`。普通 PUSH 的所有值均作为数据，包括字面量 ID 及其后的字节。id 沿用 `deadline_ms:nonce`，nonce 为 1～64 字节，截止时间最多在未来 24 小时。同一源键与其他类型共用 ID。命令、参数、元素顺序、方向或目标变化会得到 IDCONFLICT。

**断连或 UNKNOWN 后**先查 `BR.RESULT source id WITHSTATUS`。原有 `BR.RESULT source id` 继续返回原回复。WITHSTATUS 也适用于旧类型的回执。

| 返回 | 处理 |
| --- | --- |
| `[COMMITTED, reply]` | 原请求已提交，reply 可以是空值、整数、二进制值或数组。空值也能证明当时已完成一次空队列操作 |
| `[MISSING, null]` | 当前快照未查到回执，原请求仍可能在途。在有效期内仅可用原命令、原参数和原 ID 恢复 |
| `IDEXPIRED` | 结果已过期，需业务对账。无 ID 的写入同样不能盲目重放 |

## 模块参数

每个参数均以一个 `name=value` 传入。未知或重复的名称会导致加载失败。

| 名称 | 默认值 | 用途 |
| --- | --- | --- |
| `backend` | `tikv` | 另可指定 `memory`，仅用于单进程测试 |
| `pd_endpoints` | `127.0.0.1:2379` | 逗号分隔的 PD 地址，不与 memory 同用 |
| `owner`、`epoch` | 均为 1 | 当前节点使用的固定持有者和版本，正整数 |
| `worker_threads` | 4 | Tokio 工作线程数，1 至 128 |
| `max_inflight` | 256 | 最多挂起 1 至 4096 个请求，满时返回 BUSY |
| `timeout_ms` | 5000 | 异步处理时间上限，1 至 120000 毫秒 |
| `write_batch` | 16 | TiKV 跨键合批上限，取 1 到 16。设为 1 关闭跨键合批，保留同键递增合批 |
| `point_cleanup` | 1 | GET 快照只对已确认提交的普通锁按键清理。设为 0 恢复 SDK 按 Region 清理 |
| `write_wait_us` | 1000 | 在途队首不超过两批容量、计划并发低于 8 时，排队达到预算可放宽权重，仍须取得 8 路硬名额。0 关闭，固定并发时忽略 |
| `write_adaptive` | 1 | 根据积压和排队耗时调整并发及每批上限。设为 0 固定 8 路并发。两种模式每批编码键和输入值合计最多 64 KiB |
| `cache_entries` | 0 | 0 关闭缓存，最多 4096 项。按条目限制，单个值最大 1 MiB |

`INFO bifrost` 显示接收量、在途数、过载拒绝、断连、超时、错误及缓存统计。`bifrost_grouped` 统计已确认事务中并入队首的额外命令数（不含队首）。`bifrost_read_snapshots` 统计 TiKV 读取申请快照的次数。`bifrost_cross_batches` 和 `bifrost_cross_keys` 分别统计确认提交的跨键批次及其中的成功命令，`bifrost_cross_splits` 统计退回单键处理的批次数，`bifrost_cross_isolated` 统计在跨键批内被单独拒绝的命令数。缓存命中仍要访问 TiKV 校验分区版本。过期记录在读取时过滤，可用 [bifrost-ctl 按槽回收](phase3.md#p32-到期与按槽回收)。写入返回 UNKNOWN 或连接中断时，数据可能已经提交。尤其不要盲目重发 `BR.INCRBY` 或 `BR.HINCRBY`。计数场景可用 [BR.INCRBY … ID 与 BR.RESULT](phase3.md#p31-递增请求-id-与结果查询)。

## 手动交接一个槽

运维工具直接访问 TiKV，不增加 Valkey 命令。以下示例针对测试槽 903，键可用 `{demo}counter`。在独立的测试环境操作。

1. 用 `owner=1 epoch=1` 启动节点 A，用 `owner=2 epoch=2` 启动节点 B。两个进程指向同一个 TiKV。先在 A 写入测试键。
2. 停止该槽的新请求，等待旧节点在途操作完成。查询状态，确认预期持有者和版本后交接。

```sh
target/release/bifrost-ctl 127.0.0.1:2379 903
target/release/bifrost-ctl 127.0.0.1:2379 903 1 1 2
target/release/bifrost-ctl 127.0.0.1:2379 903
```

3. 最后一条应报告 `owner=2 epoch=2`。A 的旧连接现在返回 FENCED，B 可以读到原值。使用 Valkey Cluster 时还需将路由切到 B，再恢复流量。完整过程见 [三节点测试](tests/cluster.py)。
4. 结果不明时先查询状态。若需要切回 A，应从 2/2 交接给 1，并以新版本 3 重新配置 A。旧版本不能复用。

每个未初始化的槽都默认归 1/1。其他节点只有在对应槽的 TiKV 授权与自身配置匹配后才能服务。一个进程只配置一对持有者和版本，适用于验证受控交接。工具不自动分配全量槽、不管理 Valkey 路由，也不承担自动故障转移。

## 导出、恢复与校验

`bifrost-ctl export PD FILE` 创建全量快照，`bifrost-ctl verify FILE` 离线检查文件。只向停流的空目标执行 `bifrost-ctl import PD FILE`，再用 `bifrost-ctl verify PD FILE` 比对全部记录。文件限 64 MiB、65,536 条物理记录。08 本地版本只校验，不随文件迁移，恢复时创建新代次。含 P20 保护数据时使用 BFRST009，其余含 APPLYV 回执时使用 BFRST008，否则含其他条件写回执时使用 BFRST007，否则含整键操作回执时使用 BFRST006，否则含 List 或列表回执时使用 BFRST005，否则含 ZSet 或浮点回执时使用 BFRST004，其次含 Set 或转移结果时使用 BFRST003，其余库沿用纯 String 的 BFRST001 或包含 Hash 及其结果的 BFRST002。新工具可读取以上九种单文件格式。操作前阅读[恢复步骤及一致性边界](phase3.md#p35-快照离线恢复与核验)和[多类型备份规则](phase5.md#p57-旧版升级与-hash-备份原子恢复)。

超过单文件限制时，在独立目录执行 `bifrost-ctl export-shards PD FILE`，成套保留 FILE 和 FILE.parts。verify 和 import 自动识别新旧格式。分片全量上限为 512 MiB、1,048,576 条，需额外内存。导出中断用 resume-export 核对原时间戳，导入中断先查证，再按[手册](phase36.md)用 resume-import 检查已落盘前缀。分片导入期间整库隔离，目标校验通过后仍须完成原控制端封存和换代。

用 `bifrost-ctl PD SLOT check OWNER EPOCH` 对单槽做只读检查。例如交接前运行 `target/release/bifrost-ctl 127.0.0.1:2379 903 check 1 1`。工具按一个快照校验授权、类型、回执、代次、计数、双向索引及列表位置连续性。records 含当前代物理记录和未清理的过期数据，retired 单列旧代索引数。检查沿用归档上限，遇到损坏或授权不符会失败，不自动修复。详见 [P7 验收记录](phase7.md) 和 [P8 恢复演练](phase8.md)。

## 正确性验收

当前只在本地验证，GitHub Actions 已停用。每项记录复现方法、通过情况、失败与未覆盖风险。按快速运行章节准备工具后，在仓库根目录运行 `bash tests/regression.sh` 串行执行 P3～P44 共 38 套，或用 `bash tests/regression.sh 40 41 42 43 44` 只跑指定套件。P11～P15 共用参数 `11-15`。脚本在 `target/regression.*` 逐项保留日志，任一步失败即停。不会自动重放不确定的写入。[P34](phase34.md) 和 [P39](phase39.md) 分别需要本地保留基线提交 `bb2306d`、`9ee2e56` 的 Git 对象，Git 须支持 `--no-lazy-fetch`。P40、P43、P44 还需要 `ae995e9`。P39、P40、P44 会在独立目录离线编译旧版，请事先备齐锁定的依赖。不要并行运行套件。

也可按快速运行章节导出 release 模块路径，分别运行以下命令。

```sh
bash tests/correctness.sh
python3 tests/leader.py
bash tests/phase4.sh --seed 460 --rounds 32 --steps 128
bash tests/phase5.sh
bash tests/phase6.sh
bash tests/phase7.sh
bash tests/phase8.sh
bash tests/phase9.sh
bash tests/phase10.sh
bash tests/conditional.sh
bash tests/phase16.sh
bash tests/phase17.sh
bash tests/phase18.sh
bash tests/phase19.sh
bash tests/phase20.sh
bash tests/phase21.sh
bash tests/phase22.sh
bash tests/phase23.sh
bash tests/phase24.sh
bash tests/phase25.sh
bash tests/phase26.sh
bash tests/phase27.sh
bash tests/phase28.sh
bash tests/phase29.sh
bash tests/phase30.sh
bash tests/phase31.sh
bash tests/phase32.sh
bash tests/phase33.sh
bash tests/phase34.sh
bash tests/phase35.sh
bash tests/phase36.sh
bash tests/phase37.sh
bash tests/phase38.sh
bash tests/phase39.sh
bash tests/phase40.sh
bash tests/phase41.sh
bash tests/phase42.sh
bash tests/phase43.sh
bash tests/phase44.sh
```

[Phase 3](phase3.md) 的入口重新构建模块，忽略外部 `BIFROST_TEST_PD`，只操作临时回环数据库。单独运行的 `tests/leader.py` 验证三个 TiKV 投票副本的故障恢复。

[Phase 4](phase4.md) 使用相同依赖，另需支持 SIGSTOP、SIGCONT 的 Linux 或 macOS。运行 `bash tests/phase4.sh` 执行全套故障检查及短版随机回归。长版命令为 `bash tests/phase4.sh --seed 460 --rounds 32 --steps 128`。脚本自建可丢弃的三副本及单副本集群，在专用临时库推进 GC，暂停和终止测试子进程。切勿将 `target/fault` 或任何启用 `fault-injection` 的产物部署到实际服务。

[Phase 5](phase5.md) 在同一环境运行 `bash tests/phase5.sh`，验证 Hash 与原生 Valkey 的差分结果、并发历史、跨类型转换、槽交接、回收、恢复和提交故障。脚本分别构建 release 和 fault 模块。

[Phase 6](phase6.md) 的 `bash tests/phase6.sh` 验证 Set、同槽集合运算、幂等转移、混合类型恢复、原生差分、并发历史和故障注入。

[Phase 7](phase7.md) 的 `bash tests/phase7.sh` 验证有序集合、混合类型运算、双索引、崩溃续写、回执与完整性检查。

[Phase 8](phase8.md) 的 `bash tests/phase8.sh` 验证列表顺序、队列转移与回执、故障恢复、五类型归档和位置检查。

[Phase 9](phase9.md) 的 `bash tests/phase9.sh` 验证五类型整键操作、分页、回执、交接、并发、归档及提交故障。

[Phase 10](phase10.md) 的 `bash tests/phase10.sh` 验证条件事务、历史线性一致性、提交断点、三副本故障和恢复。`bash tests/conditional.sh` 验证 [P11 快照](phase11.md)、[P12 续期](phase12.md)、[P13 混合动作](phase13.md)、[P14 调用进程恢复](phase14.md)与 [P15 任务接管](phase15.md)，需要包含 sqlite3 的 Python 3.10+。建议逐套运行，避免多个临时集群争用本地资源。

[Phase 16](phase16.md) 的 `bash tests/phase16.sh` 覆盖签发版本、订单与事件原子性、独立模型、有界线性化检查、故障恢复和对账。只在本机使用临时 SQLite 日志及临时 Valkey、PD、TiKV 实例。

[Phase 17](phase17.md) 的 `bash tests/phase17.sh` 覆盖跨槽投递、事务收件箱、进程中断、独立恢复、状态模型、并发历史和三副本故障。测试使用本地临时实例，不需要配置线上端点。

维护工具在检查、导出、比对、导入空库检查和过期清理时核对 PD 全局 GC 安全点。遇到 `ERR snapshot expired at PD GC safe point` 时丢弃过期扫描结果，用新快照重新核对。清理可能已提交前面的删除。导入遇到 UNKNOWN 或断连须先核实目标状态和原事务结果。

[Phase 18](phase18.md) 的 `bash tests/phase18.sh` 验证身份、切换代次、证据、未决请求、进程中断、独立备份、并发与三副本恢复。

P19～P23 入口在本机分别验证独立控制集群、服务端写入隔离、固定订阅与分开确认、分段归档、组合故障恢复。分项结果、已修复的问题和剩余限制见各阶段验收记录。长时间随机回归可按 [P23](phase23.md) 中的种子重现。

[Phase 24](phase24.md) 的 `bash tests/phase24.sh` 验证动态版本、过期发布者、历史汇总、独立恢复、并发与故障。

P25～P29 验证可查证的管理操作、独立重建、保留策略、多个部署之间的冷切换和随机故障。请串行运行，避免多组隔离的 PD 和短连接同时耗尽本机资源。详见 [P29 组合验收](phase29.md)。

P30～P34 依次验证封存前完整性、分批历史重建、单一数据集的长生命周期、双三副本故障与旧版升级。五套日志齐全时自动运行 [P34 日志核验](tests/p34_verify.py)。使用方法见 [P34](phase34.md)。

P35～P39 依次验证独立检查点、容量与分片、存储和时间故障、双集群分区、同一数据集跨版本恢复。五套日志齐全时还会自动运行 [P39 独立核验](tests/p39_verify.py)，重算入账顺序、请求摘要、成员责任与余额，另做日志篡改负对照。上轮评审见 [P39](phase39.md)。

P40～P44 验证在途事务隔离、独立审批、未决请求、长历史和三轮连续恢复。五套日志齐全时自动执行 [P44 独立核验](tests/p44_verify.py)。完整验收另用 [P44 复验步骤](phase44.md#完整复验) 核对主日志、全部分套日志和四组核验结果。

## 分项复现

Rust 单测及内存并发测试只需编译工具链。其余测试使用 Python 3.10+ 标准库，在 PATH 中查找 `valkey-server`、`valkey-cli`、`pd-server` 和 `tikv-server`。先按上文构建并导出 `BIFROST_MODULE`。不设置时测试使用 debug 产物。

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
python3 tests/module.py
python3 tests/stack.py cargo test --locked -- --ignored
python3 tests/stack.py --split cargo test --locked -- --ignored
python3 tests/faults.py
python3 tests/stack.py python3 tests/module.py
python3 tests/stack.py python3 tests/cluster.py
python3 tests/cross.py
python3 tests/regions.py
python3 tests/recovery.py
python3 tests/consistency.py
python3 tests/receipts.py
python3 tests/sweep.py
python3 tests/strings.py
python3 tests/multi.py
python3 tests/restore.py
python3 tests/leader.py
```

`tests/stack.py` 启动绑定回环地址的临时 PD 和 TiKV，测试完成后自动关闭并清理数据。`regions.py` 和 `recovery.py` 自建临时栈，分别测试 Region 切分和终止临时 TiKV 后的恢复。不要把 `BIFROST_TEST_PD` 手动指向已有环境，测试会写入数据并修改槽位归属。

## 历史实验归档

### Phase 2 跨 Region 写入

保留悲观当前读和预写检查。加锁阶段的明确死锁在确认回滚后处理，已锁齐的写集合直接暂存。跨键合批按压力调节并发。`INFO bifrost` 提供分阶段耗时、实际 1PC / 2PC 确认数、锁冲突与拆批原因。Phase 2.0～2.3 的本机 100 并发跨区递增在五轮直接对照中吞吐提高 15.7%，写 P99 从 8.23 升至 9.73 ms。参见[逐项压测、尾延迟回退、指标口径和复现步骤](experiments/phase2/README.md)。

Phase 2.3 到最终版的六轮单副本对照中，90% 读负载的写 P99 从 26.31 降到 19.19 ms，分槽纯写从 9.22 升到 15.60 ms。三副本同机测试下，90% 读负载的写 P99 从 67.66 升到 81.56 ms。详见[Phase 2.4～2.8 逐项对照和复现步骤](experiments/phase2/tail/README.md)。新的 `INFO bifrost` 字段包含 `lane_member_wait_p99_us`、`cross_member_wait_p99_us`、`txn_prewrite_p99_us` 等累计分桶上界。区间统计和清锁、排队计数见[架构说明](architecture.md)。

### 早期跨键合批与错误隔离

在同一个临时 TiKV 上交替测试原版与最终版，100 条连接写入 1,024 个不同槽的键，三轮中位数如下。

| 负载 | 原版 → 最终版（次/秒） | 写 P99（毫秒） |
| --- | ---: | ---: |
| 分槽 INCRBY | 13,347 → 39,372 | 13.63 → 4.57 |
| 分槽 SET，256 字节 | 13,291 → 35,697 | 14.27 → 6.86 |
| 元数据和业务键分属不同 Region 的 INCRBY | 4,968 → 16,193 | 37.28 → 11.22 |

加入约 20% 非整数错误后，启用批内错误隔离使合法写入从每秒 10,006.5 次升至 25,611.9 次。单热点在最终版对照中吞吐下降 2.7%。本机独立重启测试波动明显，见[逐项压测、回退结果和复现步骤](cross-performance.md)。

历史分阶段计时、双实例死锁复现和键布局实验见[跨 Region 悲观写入分析](experiments/regions/README.md)。

### 上一轮五项优化的本机验证

100 条连接、每轮 10 万次同键递增，Rust 客户端三轮中位数为 **44,130 次/秒**，P99 为 2.75 毫秒。原 Python 客户端单轮为 24,953 次/秒。每轮均验证返回值完整覆盖 1 到 100,000。五项优化的独立对照、混合负载尾延迟与复现命令见 [性能验收](performance.md)。

### 优化前的本机基线

macOS ARM64，Valkey 9.1.0 开启 4 个 I/O 线程，单实例 TiKV 8.5.2 与 PD 8.5.2。PD 使用 Rosetta 运行 x86_64 发行包。以下为 Release 构建的单轮观测，包含本机回环网络和 Python 客户端开销。

| 测试 | 结果 |
| --- | --- |
| 100 个连接各递增 1000 次，同一键 | 返回值完整覆盖 1 至 100000，约 930 次写入/秒 |
| 8 个连接，4000 次热点读取，值长 256 字节，缓存关闭 | 12997 次/秒，P99 为 0.922 毫秒 |
| 相同热点，缓存容量 128 项 | 21751 次/秒，P99 为 0.570 毫秒 |
| 64 个客户端在请求被接受后丢弃回包 | 最终计数 64，在途请求清零，卸载成功 |
| 三主节点、同一 TiKV | MOVED、ASK、旧节点缓存失权、重复交接拒绝及切换后读写均通过 |

上表为优化前的基线，当时同槽写入共享元数据锁。以上数字不能推断跨机房、多副本或生产集群容量。
