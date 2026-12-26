# P10 键版本、条件事务与正确性验收

基线 `d1855c6`。仅 DB 0、同槽。客户端在读取后计算，服务端在 TiKV 悲观锁齐后验证全部条件并一次提交。保留同键顺序、PD 时间、锁后当前读、owner/epoch、缓存版本检查、服务端预写校验与提交确认。

## 协议

| 命令 | 返回与边界 |
|---|---|
| `BR.VERSION key` | [类型, 令牌]，含 none 和五种类型 |
| `BR.GETV key`、`BR.HGETV key field` | [值或 null, 令牌]，字段读取返回整键令牌 |
| `BR.MGETV key ...` | 1～16 个同槽键，同快照按原顺序返回 GETV 列表。活跃非 String 返回 WRONGTYPE |
| `BR.CAS key token value [PX ms或KEEPTTL] [ID id]` | 仅 String 或缺失键。默认清除 TTL，PX 为锁后相对期限 |
| `BR.CASDEL key token [ID id]` | 条件删除任意活跃类型，缺失返回 0 |
| `BR.MCAS n key token value ... [CHECK m key token ...] [ID id]` | 至少一项 String 写入，可附加任意类型的只检查键，最多共 12 个不同键，值合计最多 4 MiB。写入保留已有 TTL |
| `BR.HCAS key token field value [ID id]` | 按整个 Hash 版本写单字段，允许创建，保留已有 TTL |

所有条件命中并写入返回 1，任一版本失效返回 0。先验证令牌再检查写入目标类型。非法参数、重复目标或检查键、跨槽和容量溢出整笔拒绝。令牌是并发控制数据，不能替代权限检查。无 ID 的冲突不写入。显式 ID 绑定原始首键和有序参数，成功和条件不成立均保存回执，原 ID 恢复先检查回执。UNKNOWN 或断连禁止盲目重放。

## P10.0 条件写契约与完整键身份令牌

- V1 令牌以小写十六进制传输，包含存储身份、恢复代次、owner/epoch、最近业务写版本、绝对期限、类型、完整键名与 CRC32。校验码只用于输入检查，服务端须从当前记录重新生成令牌并核对。
- `cargo test --locked --lib` 31 项通过，18 项需要 TiKV 另跑。覆盖空键、二进制、最大键长、u64 上限、损坏、截断与错键。
