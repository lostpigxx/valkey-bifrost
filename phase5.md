# Phase 5 多类型与 Hash

基线为 `8c58187`。沿用 DB 0、BR. 前缀、二进制参数、槽授权和事务确认规则。单独运行 Python 验收时，按 README 设置 BIFROST_MODULE，并使用对应构建目录的 bifrost-ctl。每项均使用临时数据库。

## P5.0 类型与编码

`BR.TYPE key` 返回 none、string 或 hash，过期视为不存在。原 02 键仍保存 String 的 8 字节绝对期限和任意字节。Hash 使用精确的四字节标记 `42 46 48 01`，比最短的合法旧记录短。04 + 槽号 + 键名保存大端 u64 对象代次、u64 绝对期限、u32 字段数、u32 字段和值总字节数。代次取创建时分区的新 revision，不能为零或超过当前 revision。授权 epoch 只标记交接。不可混用旧模块或旧维护工具。

本机 `cargo test --locked` 27 项常规测试和 `python3 tests/p5_hash.py` 通过，内存与切分 TiKV 均验证空值、二进制标记作为 String 内容和到期。缺失或损坏的头部拒绝读取。

## P5.1 Hash 字段读写、计数与二进制键

`BR.HSET key field value`、`BR.HSETNX`、`BR.HGET`、`BR.HDEL`、`BR.HEXISTS`、`BR.HLEN`、`BR.HSTRLEN`。物理字段为 05 + u16 槽号 + u16 键长 + 键名 + u64 代次 + 字段。字段最长 1024 字节，值最长 1 MiB，每对象最多 1024 个字段且字段名和值合计不超过 4 MiB。写入沿用同键队列，悲观锁定分区、业务键、头部及命令涉及的字段，带期限时同时锁住可能的新代次，再按 PD 时间判断。整笔暂存、服务端预写检查和确认不变。最后一个字段删除时一并删除头部和类型标记。

本机 `python3 tests/p5_hash.py` 双后端通过。覆盖空字段、空值、二进制、覆盖、重复删除、NX、计数、长度和对 String 的类型错误。

## P5.2 多字段原子修改与一致快照枚举

`BR.HSET key field value [field value ...]` 最多 16 对，重复字段最后一项生效，返回新增字段数。`BR.HDEL` 至多 16 个字段，去重计数。`BR.HMGET` 保留顺序、重复项与空缺。`BR.HGETALL`、`BR.HKEYS`、`BR.HVALS` 在一个快照枚举本代字段并校验计数及总字节。HGETALL 在 RESP2 返回交替数组，RESP3 返回 map。每次成功修改整对象版本推进一次。

本机 `python3 tests/p5_hash.py` 双后端通过。验证重复字段、16 对边界、过大参数、整对象超限时无部分写入、两种协议及 80 次写与 80 次并发双字段读，无混合值。

## P5.3 Hash 原子递增、请求去重和结果查询

`BR.HINCRBY key field delta [ID deadline_ms:nonce]` 与 `BR.INCRBY` 共用键级 ID 空间和 `BR.RESULT key id`，保留期沿用 24 小时上限。结果与写入同事务。原 String 结果仍为 16 字节，Hash 追加字段长度和原始字段，即使字段为空也能区分。不同命令、字段或增量复用同一 ID 都返回 IDCONFLICT。同参数重试返回原结果，不受删除和重建影响。空查询不能授权重放。

本机 `python3 tests/p5_hash.py` 和 `python3 tests/receipts.py` 双后端通过。12 路并发同 ID 均得到 5，后续独立递增连续到 17；旧接口 16 路竞争、过期、整数错误、溢出和删除后查询均符合预期。

## P5.4 跨类型覆盖、整键期限与旧代次隔离

`BR.EXISTS/DEL/EXPIRE/PEXPIRE/TTL/PTTL/PERSIST` 作用到整个对象。字段修改保留对象期限。SET 遵守 NX/XX 和 KEEPTTL，MSET 会覆盖 Hash 并删除期限，MGET 对 Hash 返回空。读取活跃 Hash 的 String 值、对 String 使用字段命令均返回 WRONGTYPE。遇到 Hash 标记的跨键合批在暂存前回滚，走会锁定头部的单键路径。已提交的结果记录独立于对象存活期。

本机 `python3 tests/p5_hash.py`、`python3 tests/strings.py` 和 `python3 tests/multi.py` 双后端通过。覆盖条件替换、过期再创建、删除再创建、立即到期、跨类型覆盖后读取、错误路径不修改值。

## P5.5 HSCAN、到期清理和分代字段回收

`BR.HSCAN key cursor [MATCH pattern] [COUNT n] [NOVALUES]` 从 0 开始，按字段字节顺序扫描。COUNT 默认 10，最大取 1024，按匹配前字段数计；空页不表示结束，以返回的游标 0 为准。MATCH 支持二进制 *、?、转义和字符类，模式最多 1024 字节。游标是含键校验码、分区 revision 和偏移的十进制不透明字符串，原样传回，不能按 64 位整数截断。每页独立校验授权并从同一快照读取整对象。分区改变可返回 STALECURSOR，须从 0 重新扫描。相邻键在同一分区也可能使游标失效。

`bifrost-ctl PD SLOT sweep OWNER EPOCH` 锁后复核头部、代次和期限，逻辑删除推进版本，物理删除历史字段不推进版本。删除字段时追加 fields_deleted 计数。内存后端在替换时同步清除旧代。本机 `tests/p5_hash.py`、故障构建的 `tests/p5_sweep.py` 和原 `tests/sweep.py` 均通过，包括过期后同名字段重建、清理与续期交错、重复回收、类型覆盖与结果到期。

## P5.6 Hash 字段缓存及槽交接隔离

HGET 复用现有有界缓存与在途读取合并。每次读取先在新快照核对 owner、epoch、分区 revision 和对象期限，按含对象代次与完整二进制字段的物理键缓存值或缺失。HMGET 和枚举直接使用一致快照。

本机故障构建 `python3 tests/p5_cache.py` 和 `python3 tests/p5_hash.py` 通过。覆盖命中、缺失后新增、迟到回填、过期重建、两实例 12 路同 ID 竞争与不同字段更新、交接时旧写者、旧缓存与旧授权进程重启。未提供在线迁槽。

## P5.7 旧版升级与 Hash 备份原子恢复

`bifrost-ctl export/import/verify` 维护范围扩展为 [01,06)。纯 String 仍输出 BFRST001，有 Hash 或其结果记录时使用 BFRST002，沿用长度限制、CRC32、PD 安全点和空目标一次提交。导出只保留当前代次，已过期但尚未清理的对象保留绝对期限；不包含删除或覆盖后遗留的旧代字段。比对采用同样规则。导入拒绝旧代、孤立字段、错误标记、非法计数、总字节不符和结果损坏。升级须先停流、备份并统一替换模块和工具，回退须恢复原备份，不能让旧版直接写入多类型库。

本机 `python3 tests/p5_restore.py` 通过。手工构造的旧版槽根与 String 可直接导入，跨页排除 16 个已删除字段，校验拒绝 12 份重新计算 CRC 的损坏文件，目标仍为空。跨集群恢复后字节、1 MiB 字段、空值、TTL、授权与原 ID 结果一致。原 `tests/restore.py` 的 8 份损坏输入及完整恢复也通过。
