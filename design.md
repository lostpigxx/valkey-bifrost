# Bifrost 设计与验收

[开发计划](ROADMAP.md)定义 V1.0 的产品边界。首次上线使用独立空库，开发期不承担历史格式、内部接口或工具的兼容义务。下表列出当前存储设计与对应的验证入口。编号与[回归脚本](tests/regression.sh)对应，拆分后的组合尚未验收。

[存储架构](architecture.md) · [命令兼容范围](docs/compatibility.md) · [恢复手册](docs/operations/recovery.md) · [历史原型与实验归档](docs/ARCHIVE.md)

| 扩展 | 设计约束 | 验收入口 |
| --- | --- | --- |
| P3.0 一致性回归 | 每次自建临时环境，覆盖单 Region、切分、故障与重启 | [统一入口](tests/correctness.sh) |
| P3.1 递增结果 | 授权、结果和业务值在一个写事务中，失去确认可用原 ID 查询 | [请求重试](tests/receipts.py) |
| P3.2 过期回收 | 快照筛选，锁后复查，绝不按旧快照直接删除 | [清理](tests/sweep.py) |
| P3.3 单键 String | 条件、原值和期限在同一锁定视图判断，无变更分支不推进版本 | [单键协议](tests/strings.py) |
| P3.4 同槽多键 | 整体提交或拒绝，读使用同一个快照 | [多键原子性](tests/multi.py) |
| P3.5 备份 | 全量快照、校验后恢复到空库，绝对期限不重置 | [恢复演练](tests/restore.py) |
| P4.0～P4.2 提交与并发 | 按实际提交边界注入故障，按调用先后验证完整历史，失去多数不能误报成功 | [故障入口](tests/phase4.sh) |
| P4.3～P4.4 交接与到期 | 旧代次不能重新取得授权，快照候选必须锁后复核 | [交接](tests/p4_handoff.py)、[到期](tests/p4_expiry.py) |
| P4.5 恢复 | 拒绝越过 PD 安全点的维护快照，导入进程中断后核对整库 | [安全点](tests/p4_gc.rs)、[导入](tests/p4_dr.py) |
| P4.6 组合故障 | 用可复现的事件顺序核对值、版本、授权和历史结果 | [随机回归](tests/p4_random.py) |
| P5.0～P5.2 类型与字段 | 区分二进制 String 和集合标记，字段、头部和版本原子写入，读取使用一个快照 | [协议与并发](tests/p5_hash.py) |
| P5.3～P5.4 递增与期限 | 结果绑定命令与字段，跨类型替换、删除和到期后不能复活旧值 | [事务故障](tests/p5_faults.py)、[差分](tests/p5_diff.py) |
| P5.5～P5.6 扫描与交接 | 游标和缓存验证版本，回收复核代次和授权 | [旧字段回收](tests/p5_sweep.py)、[缓存与交接](tests/p5_cache.py) |
| P5.7～P5.8 恢复与回归 | 全库校验、确认丢失和并发历史验证 | [导入](tests/p5_restore.py)、[历史](tests/p5_history.py)、[统一入口](tests/phase5.sh) |
| P6.0～P6.2 集合 | 统一对象布局，校验代次、成员和计数 | [成员、枚举和游标](tests/p6_set.py) |
| P6.3～P6.5 集合事务 | 同一快照计算，原子转移和覆盖，输出补锁后重新判定 TTL | [并发历史](tests/p6_history.py)、[锁后复查](tests/p6_lifecycle.py) |
| P6.6～P6.7 生命周期 | 清理不能误删新代，转移结果可跨交接和恢复查询 | [恢复演练](tests/p6_restore.py) |
| P6.8 正确性回归 | 对照原生 Valkey，在真实故障下检查成员守恒与结果一致 | [本地入口](tests/phase6.sh)、[故障测试](tests/p6_faults.py) |
| P7.0～P7.3 有序集合 | 分数编码单调，同分成员按原始字节排序，条件和批量更新保持两种索引一致 | [编码](src/protocol/score.rs)、[命令与原生对照](tests/p7_zset.py) |
| P7.4～P7.6 回执与集合运算 | 原子保存 ZINCRBY 结果，区间删除和同槽 STORE 在锁后当前读上计算 | [并发历史](tests/p7_history.py)、[故障矩阵](tests/p7_faults.py) |
| P7.7～P7.8 生命周期和检查 | 迟到填充不覆盖新值，回收不越代，单槽只读检查与混合归档共用校验器 | [过期与缓存](tests/p7_lifecycle.py)、[恢复演练](tests/p7_restore.py) |
| P7.9 正确性回归 | 原生差分、崩溃后独立写入、真实跨 Region 与选主 | [本地入口](tests/phase7.sh)、[差分](tests/p7_diff.py)、[崩溃续写](tests/p7_recovery.py) |
| P8.0～P8.3 列表 | 按位置保存重复元素和空值，单快照读取，整键限制和顺序更新 | [协议与边界](tests/p8_list.py)、[原生差分](tests/p8_diff.py) |
| P8.4～P8.5 队列转移与回执 | 同槽两端一起提交，记录返回值，即使第一次操作没有取到元素也可确定结果 | [并发历史与守恒](tests/p8_history.py)、[版本上限](tests/p8_revision.py) |
| P8.6～P8.7 生命周期与归档 | 位置复用不读到旧值，回收不越代，检查元素位置连续性与总字节数 | [生命周期](tests/p8_lifecycle.py)、[五类型恢复](tests/p8_restore.py) |
| P8.8 正确性验收 | 真实跨 Region 提交故障、失去多数派与选主后核对回执和两端序列 | [本地入口](tests/phase8.sh)、[故障注入](tests/p8_faults.py) |
| P9.0～P9.4 同槽整键 | 统一五类型的可见性、授权和版本规则，同槽多键写入、移动和复制均一次提交 | [整键计划](src/storage/collection/keys.rs)、[五类型矩阵](tests/p9_keys.py) |
| P9.5～P9.6 遍历与回执 | 每页单一快照，交接拒绝旧游标。按首键持久化请求和结果，历史回执与当前数据独立 | [遍历](tests/p9_scan.py)、[回执](tests/p9_receipts.py) |
| P9.7 生命周期 | 源和目标到期竞争、旧代回收、共享分区版本上限、快照恢复 | [控制时序](tests/p9_lifecycle.py)、[容量与版本](tests/p9_limits.py)、[归档](tests/p9_restore.py) |
| P9.8～P9.9 正确性验收 | 对照原生状态，检查跨进程历史，故障后联合核对数据和回执 | [本地入口](tests/phase9.sh)、[并发](tests/p9_history.py)、[断点](tests/p9_faults.py) |
| P10.0～P10.2 键版本 | 整键水位与所有业务写同事务，字段和值必须与令牌同一快照 | [版本矩阵](tests/p10_version.py) |
| P10.3～P10.6 条件写 | 全部条件锁后验证，成功和冲突都可以原子记录回执 | [条件写](tests/p10_cas.py)、[回执](tests/p10_receipts.py) |
| P10.7～P10.9 恢复与一致性 | 导入切换代次，断点检查版本、值、期限与回执，状态模型核对可串行顺序 | [本地入口](tests/phase10.sh) |
| P11 多类型快照 | 同一时间判断类型、期限与代次，Hash 多字段禁止拼接不同快照 | [并发重建](tests/p11_snapshot.py) |
| P12 条件期限 | 锁后过期不能续期，恢复原响应不延长租约 | [续期断点](tests/p12_lease.py) |
| P13 混合原子写 | 先验证所有目标和依赖，任意末项失败时不得部分写入 | [状态模型](tests/p13_apply.py)、[集群](tests/p13_cluster.py) |
| P14 客户端 | 发送前持久化身份，断连后只查回执 | [进程故障](tests/p14_client.py) |
| P16 版本回执 | 返回同一事务产生的版本，历史结果不能获得新版本 | [版本](tests/p16_versions.py)、[跨节点](tests/p16_cluster.py) |
| P18 Region | 上下两段都可路由后才视为切分就绪 | [PD 可见性](tests/p18_regions.py) |
| P33 多副本 | 查证提交结果，交接后旧入口拒绝写入 | [多数派](tests/p33_partition.py) |
| P36 分片快照 | 核验行数、大小、次序、快照身份和恢复进度 | [单文件](tests/p36_limits.py)、[分片](tests/p36_shards.py) |
| P37 持久化故障 | 发布中断、过期、日志不可写、残留锁与热缓存 | [文件](tests/p37_files.py)、[时钟](tests/p37_time.py) |
| P38 多节点 | PD 换主、失去多数、请求与响应隔离 | [三 PD 三 TiKV](tests/p38_topology.py) |
| P40 恢复代次 | 导入与建槽互斥，拒绝恢复前已准入的旧写 | [在途写入](tests/p40_admission.py)、[交错](tests/p40_restore.py) |
| P42 未决请求 | 日志或回执缺失时不推断执行结果 | [WAL 与回执](tests/p42_model.py) |
| P43 容量与 GC | 逐项核验分片快照边界、损坏检测与快照失效 | [容量](tests/p43_capacity.py)、[存储](tests/p43_storage.py)、[GC](tests/p43_gc.rs) |
