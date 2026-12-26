# P8 List 设计与正确性验收

基线 `0f20000`。只在本机隔离环境运行。沿用 TiKV 悲观事务、锁后当前读、PD 时间、owner/epoch 校验、提交确认和本地同键队列。

## P8.0 List 类型、位置编码和边界校验

- 保留 01～06 和原有头部编码。02 标记为 `BFL\x01`，04 头部为 `L || generation:u64 || expires:u64 || count:u32 || bytes:u32`。07 元素键为 `07 || slot:u16 || key_len:u16 || key || generation:u64 || position:u32`，整数按大端编码，值存原始字节。
- 位置上下界由头部唯一确定为 `[0,count)`。允许重复元素和空字节串。每个列表最多 1024 项，单项最长 1024 字节。选择连续位置，移动后按新旧序列的差异写回，避免独立头尾指针漂移。
- `cargo test --locked --lib` 30 项通过，17 项需要隔离集群另跑。覆盖旧类型、最大代次、全部位置顺序、二进制键边界、越界和截断位置。

## P8.1 List 两端写入、长度、索引与单快照范围读取

- debug 模块 `python3 tests/p8_list.py` 的 basic 在内存和切分 Region 的 TiKV 上通过。对照原生 Valkey 9.1 验证多值顺序、重复与空元素、负下标、i64 两端、空范围。1024 项后整批拒绝，不改变原序列。
- 读在一个快照检查授权、头部和 07 行的连续性、字节数，结束前检查 GC 安全点。写在共享集合事务内锁定原行并补锁新增位置，每次等待后重新判断 TTL。

## P8.2 两端单项与批量弹出、条件入队

- `tests/p8_list.py` 的 pop 在两后端和 RESP2/3 均通过，原生对照批量顺序、负数拒绝、超大 count、删空和 PUSHX 未命中。原始 RESP2 帧区分缺失键单项 `$-1`、缺失键带 count 的 `*-1` 与已有列表 count=0 的空数组。

## P8.3 List 定位、修改、插入、裁剪与定向删除

- `tests/p8_list.py` 的 edit 两后端通过。逐次对照原生 Valkey 回复和完整序列。检查 LSET 缺失与越界、首个重复 pivot、LPOS 的 RANK/COUNT/MAXLEN、双向 LREM 和 LTRIM 删空。

## P8.4 LMOVE 和 RPOPLPUSH 同槽原子转移

- `tests/p8_list.py` 的 move 与 basic 在两后端通过。逐次对照四种方向、同键旋转、空源短路、错误类型和原生序列。每步检查两端元素的多重集合。核对命令键位置、跨槽拒绝、目标满载不丢源元素，已有列表保留 TTL，新目标无 TTL。

## P8.5 List 入队、弹出、转移的事务回执与 WITHSTATUS 查询

- 变长入队使用独立命令 `BR.LPUSHID key id value ...` 及 RPUSHID、LPUSHXID、RPUSHXID。普通 PUSH 末尾的 ID 与后续任意字节始终当作元素。弹出和转移允许可选尾部 `ID deadline_ms:nonce`。身份按源键、截止时间和 nonce 定位，逐字节绑定命令、元素序列、方向、目标和是否显式指定 count。沿用原有 24 小时上限。
- 回执使用 03 与 FFFD 标记，记录两段有符号计数、操作编号、二进制长度和内容。首次持久化空结果或同键无变化也推进一次版本。原 ID 恢复先检查授权和回执，再执行任何新变更。WITHSTATUS 返回 COMMITTED 或 MISSING 加原回复，IDEXPIRED 仍为错误。
- `tests/p8_list.py` 的 receipts 和旧 `tests/receipts.py` 在两后端通过。含 12 路同 ID 转移、两种协议、空值与空数组、条件入队返回 0、参数冲突、键被覆盖、跨类型冲突、截止时间和旧整数回执。Clippy 全目标通过。

## P8.6 List 版本缓存、锁后过期复查和旧代位置回收

- fault 模块 `tests/p8_list.py` 的 lifetime 和 `python3 tests/p8_lifecycle.py` 通过。按快照头部解析负索引，每次授权并按代次、版本和 TTL 复核缓存。旧填充晚于出队后位置复用，不遮蔽新值。
- 锁前插入、补锁期间源或目标到期、清理候选被同名 ZSet 覆盖、过期回执回收、跨类型读写和旧 owner 拒绝均符合预期。LPOP 暂存后断开连接，确认前读到 MISSING，随后查到原值。交接后新 owner 用原 ID 恢复且下一项未被弹出。

## P8.7 混合归档 v5 与 List 连续性只读检查

- `python3 tests/stack.py --split cargo test --locked --lib audit_list_gap_is_read_only -- --ignored` 通过。在真实 TiKV 移动一条空元素，行数和字节数均不变，制造中间缺口。两次检查和 LRANGE 均拒绝，检查不改版本。还原位置后检查恢复。
- fault 模块 `python3 tests/p8_restore.py` 从 v4 升级到 v5。五种类型同库，验证二进制、重复元素、绝对 TTL、授权、版本、整数、单值、批量、空值和空数组回执。39 份重算 CRC 的损坏文件均被 verify 和 import 拒绝，目标仍为空。丢失导入确认后直接核对目标，再导出逐字节一致。仅剩 List 回执仍使用 v5。
