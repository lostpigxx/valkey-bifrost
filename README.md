# Valkey Bifrost

**Bifrost 是一个探索性存储项目。** 我们希望验证普通 Valkey/Redis 客户端能否直接使用 TiKV 持久化存储，哪些负载值得承担分布式事务的成本，以及协议入口、存储布局和计算节点能否分别演进。

V1.0 是本轮探索的范围。每次迭代用最小实现验证一个问题，再根据结果决定继续、调整或停止。当前优先比较现有 Valkey 模块与独立 Rust 服务，最终架构尚未选定。

**当前为技术预览。** Valkey 9.1 加载 Rust 模块后，客户端通过 RESP 调用 `BR.SET`、`BR.GET` 等命令。原生 `SET`、`GET` 仍访问 Valkey 自己的键空间。

另有一个[独立 Rust 实验入口](docs/p2-clients.md)，仅供本机隔离验证，默认不构建。redis-cli 和 redis-py 已通过 `SET`、`GET`、`DEL`、`INCRBY`、`EXPIRE`、`PTTL` 基本形式的交叉读写检查。标准 `SET` 可带一组 `EX` 或 `PX`，值和期限在同一笔事务中写入。**丢失成功回复后，客户端自动重试可能[重复递增](docs/p2-clients.md#丢失一条成功回复)或[推迟到期时间](docs/p3-set-expiry.md)。**

[V1.0 探索计划](ROADMAP.md) · [同机三副本成本对照](docs/p3-cost.md) · [兼容范围](docs/compatibility.md) · [架构](architecture.md) · [设计与验证](design.md) · [备份恢复](docs/operations/recovery.md) · [变更记录](CHANGELOG.md) · [历史归档](docs/ARCHIVE.md)

已实现 String、Hash、Set、ZSet、List、TTL、[同槽键空间操作与批量读写](#同槽键空间操作)、条件事务和请求结果查询。默认使用 TiKV 悲观事务，支持可选的版本校验缓存及手动槽位交接。临时内存后端仅用于开发。

业务队列、可靠投递、历史重建和业务对账已独立归档到 Bifrost Relay。存储服务无需安装 Relay。

**首次部署**　项目尚未上线。请使用独立的全新 TiKV 数据目录，并配套使用同一版本的模块、客户端和维护工具。开发版本之间不承诺数据、备份、命令或 SDK 兼容。已有实验环境请单独保留，不要将当前模块指向先前版本的库。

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

示例按行提取令牌只适用于这里的简单值。应用请读取 RESP 数组。冲突可重新读取、计算并使用新 ID。断连或 UNKNOWN 时用原始首键和 ID 查结果。MISSING、过期及授权失败均无法证明写入失败，禁止盲目重放。恢复或交接后请重新读取令牌，已提交的回执按原 ID 查询。

| 命令 | 语义 |
| --- | --- |
| `BR.VERSION key`、`BR.GETV key` | 分别返回类型与令牌、String 值与令牌。缺失键也有令牌 |
| `BR.HGETV key field`、`BR.HMGETV key field ...` | 取一个或多个字段，返回整个 Hash 的令牌 |
| `BR.MGETV key ...`、`BR.MVERSION key ...` | 在同一快照中按顺序读取 1～16 个同槽键。前者读取 String，后者返回类型、令牌及剩余毫秒 |
| `BR.CAS key token value`、`BR.HCAS key token field value` | 按整键版本写 String 或 Hash 字段。CAS 可追加 `PX ms` 或 `KEEPTTL` |
| `BR.CASDEL key token`、`BR.CASTTL key token PX ms` | 条件删除或调整到期时间。用 `PERSIST` 替换 `PX ms` 可移除期限 |
| `BR.MCAS n (key token value)... [CHECK m (key token)...]` | 最多 12 个不同的同槽键，检查键只参与比较 |

混合写使用 `BR.APPLY n (key token action ...)... [ID id]`，最多 8 个不同的同槽键。`BR.APPLYV` 最多 12 个键，成功时还会返回写入事务产生的版本。首键必须是写目标。动作可选 `SET value`、`KEEP value`、`PX ms value`、`DEL`、`PEXPIRE ms`、`PERSIST` 或只读的 `CHECK`。详见[条件事务解析](src/protocol/compare.rs)。

条件写可追加 `ID id` 保存结果。[Python 客户端](clients/python/bifrost.py)在发送前将请求 ID 写入 SQLite 日志。进程重启后用 `pending()` 枚举未决请求，逐个调用 `resolve(ticket.id)` 查询原结果，详见[使用示例](tests/p14_client.py)。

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
| `BR.MGET key [key ...]` | 按输入顺序从同一快照读取，缺失、过期和非 String 返回空项 |
| `BR.MSET key value [key value ...]` | 同一事务覆盖并清除期限，重复键取最后一个值，输入值合计最多 4 MiB |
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

`BR.SET key value` 支持条件 `NX` 或 `XX`，期限可选 `EX seconds`、`PX ms` 或 `KEEPTTL`。条件未满足时返回空回复。`BR.TTL` 和 `BR.PTTL` 分别返回剩余秒数和毫秒数，永久键返回 -1，缺失键返回 -2。`BR.GETEX` 可在读取时修改期限，`BR.GETDEL` 可在读取时删除。

`BR.INCRBY key delta [ID deadline_ms:nonce]` 按有符号 64 位整数递增并保留有效期限。带 ID 的请求可用 `BR.RESULT key id WITHSTATUS` 查证。[单键协议用例](tests/strings.py)涵盖条件写、过期与数值边界。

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
- HINCRBY 与 INCRBY 共用同键 ID 空间。ID 最多有效 24 小时。UNKNOWN 或断连后先查 BR.RESULT，空回复不能证明失败。有效期内只能以同一命令、键、字段、增量和原 ID 恢复请求，过期后需对账。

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

**转移确认丢失时**，先用 `BR.RESULT source id` 查询。首次返回的 0 和 1 都会保存。空回复不能证明写入失败。有效期内只能用原命令、原参数和原 ID 恢复请求。ID 与源键上的递增操作共用，最长有效期 24 小时。其他 Set 写入未提供请求 ID，断连或 UNKNOWN 后须对账。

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

**断连或 UNKNOWN 后**先查 `BR.RESULT source id WITHSTATUS`。`BR.RESULT source id` 返回原回复，WITHSTATUS 同时返回查证状态。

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

`INFO bifrost` 显示接收量、在途数、过载拒绝、断连、超时、错误及缓存统计。`bifrost_grouped` 统计已确认事务中并入队首的额外命令数（不含队首）。`bifrost_read_snapshots` 统计 TiKV 读取申请快照的次数。`bifrost_cross_batches` 和 `bifrost_cross_keys` 分别统计确认提交的跨键批次及其中的成功命令，`bifrost_cross_splits` 统计退回单键处理的批次数，`bifrost_cross_isolated` 统计在跨键批内被单独拒绝的命令数。缓存命中仍要访问 TiKV 校验分区版本。过期记录在读取时过滤，可用 `bifrost-ctl PD SLOT sweep OWNER EPOCH` 按槽回收。写入返回 UNKNOWN 或连接中断时，数据可能已经提交。尤其不要盲目重发 `BR.INCRBY` 或 `BR.HINCRBY`。计数场景可用[带请求 ID 的递增和结果查询](#单键-string)。

## 手动交接一个槽

运维工具直接访问 TiKV，不增加 Valkey 命令。以下示例针对测试槽 903，键可用 `{demo}counter`。在独立的测试环境操作。

[独立 Rust 入口](docs/p6-architecture-value.md)也能参与交接。启用 `resp-prototype` 后用 `bifrost-resp 127.0.0.1:PD_PORT LISTEN_PORT [OWNER EPOCH]` 启动。最后两项一起省略时为 `1 1`。它们只声明预期授权，启动不会接管槽。客户端收到 `FENCED` 后需要确认路由并明确切换地址。

1. 用 `owner=1 epoch=1` 启动节点 A，用 `owner=2 epoch=2` 启动节点 B。两个进程指向同一个 TiKV。先在 A 写入测试键。
2. 停止该槽的新请求，等待旧节点在途操作完成。查询状态，确认预期持有者和版本后交接。

```sh
target/release/bifrost-ctl 127.0.0.1:2379 903
target/release/bifrost-ctl 127.0.0.1:2379 903 1 1 2
target/release/bifrost-ctl 127.0.0.1:2379 903
```

3. 最后一条应报告 `owner=2 epoch=2`。A 的旧连接现在返回 FENCED，B 可以读到原值。使用 Valkey Cluster 时还需将路由切到 B，再恢复流量。完整过程见 [三节点测试](tests/cluster.py)。
4. 结果不明时先查询状态。若需要切回 A，应从 2/2 交接给 1，并以新版本 3 重新配置 A。已失效的槽位代次不能复用。

每个未初始化的槽都默认归 1/1。其他节点只有在对应槽的 TiKV 授权与自身配置匹配后才能服务。一个进程只配置一对持有者和版本，适用于验证受控交接。工具不自动分配全量槽、不管理 Valkey 路由，也不承担自动故障转移。

## 导出、恢复与校验

`bifrost-ctl export PD FILE` 创建单文件快照，`bifrost-ctl verify FILE` 离线检查。只向停流的空目标执行 `bifrost-ctl import PD FILE`，再用 `bifrost-ctl verify PD FILE` 比对全部记录。单文件上限为 64 MiB、65,536 条物理记录。导入分配新的恢复代次，恢复前的版本令牌随即失效。详见[备份与恢复](docs/operations/recovery.md)。

超过单文件限制时，在独立目录执行 `bifrost-ctl export-shards PD FILE`，成套保留 FILE 和 FILE.parts。verify 和 import 识别当前版本的单文件和分片快照。分片全量上限为 512 MiB、1,048,576 条，需额外内存。导出中断用 resume-export 核对原时间戳，导入中断先查证，再按[手册](docs/operations/recovery.md)用 resume-import 检查已落盘前缀。分片导入期间整库隔离，核对原始请求、确认旧入口已隔离并验证新目标后再开放服务。

用 `bifrost-ctl PD SLOT check OWNER EPOCH` 对单槽做只读检查。例如交接前运行 `target/release/bifrost-ctl 127.0.0.1:2379 903 check 1 1`。工具按一个快照校验授权、类型、回执、代次、计数、双向索引及列表位置连续性。records 含当前代物理记录和未清理的过期数据，retired 单列旧代索引数。检查沿用归档上限，遇到损坏或授权不符会失败，不自动修复。详见[单槽只读检查](architecture.md#单槽只读检查)。

## 正确性验收

拆分后的[本地存储回归](tests/regression.sh)共 17 组，16 组首次通过，P7 的 Region 边界断言首次失败，整组重跑通过。环境、耗时和未解问题见 [V1-P0 存储基线](docs/p0-baseline.md)。旧项目的历史结果见[归档](docs/ARCHIVE.md)。

```sh
bash tests/regression.sh
# 也可以单独选择一组或多组
bash tests/regression.sh 10 11-14 16
bash tests/regression.sh 36 40 43
```

| 参数 | 检查内容 |
| --- | --- |
| 3～10 | 分别传入原阶段编号，覆盖命令、事务、故障、五种类型、TTL、槽交接与快照 |
| 11-14 | 版本快照、条件续期、混合写、通用客户端日志 |
| 16 | APPLYV 回执、PD 分区可见性和跨节点读取 |
| 33、38 | TiKV 多数派、故障换主、旧入口隔离、PD 选主及网络分区 |
| 36、37 | 单文件和分片边界、文件持久化、时钟偏差、锁与重启 |
| 40、42、43 | 恢复代次与在途事务、SDK 日志缺失、分片快照容量、损坏和 GC 安全点 |

仅使用独立本机临时集群，串行运行。完整范围建议使用 Python 3.11+，需要 SQLite、编译工具、Valkey、PD 与 TiKV。43 的容量构造器要求临时盘至少有 4 GiB 可用空间。故障构建只供隔离测试。

故障注入要求支持 SIGSTOP 和 SIGCONT 的 Linux 或 macOS。脚本会暂停和终止临时进程，在专用库中推进 GC。切勿部署 `target/fault` 或任何启用 `fault-injection` 的产物。各组用例和设计约束见[验收索引](design.md)。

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
