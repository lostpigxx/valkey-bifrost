# V1-P3.3 写入准入复用事务开始时间戳

**普通覆盖写可以少向 PD 申请一次时间戳。** 模块和独立 Rust 入口的固定操作结果一致。仍需读取两次恢复代次、等待同样的锁，并按原协议确认提交。缺少目标应用的延迟和冲突数据，`reuse-admission-ts` 默认关闭。本轮未跑压测。

## 一次覆盖写省在哪里

在本机新建单副本 TiKV 集群，用 `SET` 初始化键后，单独观察一次无选项覆盖写。先检查单 Region，再在 `02` 前缀切分，使授权条带与业务键分开。每种布局依次通过模块 `BR.SET` 和独立入口 `SET` 写入并回读。两份调试构建只改变复用开关，均关闭 [P3.1 合锁](p3-locks.md)和 [P3.2 合读](p3-reads.md)。

| 布局 | 提交确认 | 模块 SDK 取时次数 | 独立入口 SDK 取时次数 |
| --- | --- | ---: | ---: |
| 单 Region | 1PC，1 个预写响应 | 6 → 5 | 6 → 5 |
| 双 Region | 2PC，2 个预写响应 | 7 → 6 | 7 → 6 |

默认单区路径的 6 次取时包括首次准入、开启事务、两批悲观加锁、锁后复核和业务时间。跨区两阶段提交还要取得提交时间戳。候选只合并前两次取时。这里的键已有授权条带，无需补锁槽根，写入没有重试。

**计数口径。** [固定操作脚本](../tests/v1_p3_timestamps.py)在每个入口的独立进程里读取 [SDK 现有计数器](../vendor/tikv-client/src/stats.rs)的增量，期间只有这笔写入。计数发生在 [PD 重试循环](../vendor/tikv-client/src/pd/retry.rs)和时间戳批处理之前。仅在同时开启 `bench-metrics` 和 `fault-injection` 时通过 `INFO bifrost` 读取该指标。

早期对照中，独立入口的双区候选曾在 PD 端观察到 7 次处理，与默认路径相同。该次没有进程内计数，无法确定差异来源。补充 SDK 计数后的对照中，PD 端增量与表中数字一致。PD 指标覆盖整个集群，只作旁证。不能按调用数推算节省的网络往返或 P99，也不能将 [P3 未单列的耗时](p3-locks.md#为什么先看加锁)全部归给取时。

## 保留哪些检查

1. 写批次确定后，[事务客户端](../vendor/tikv-client/src/transaction/client.rs)为悲观事务取得开始时间戳。开启实验时，[首次准入](../src/storage.rs)用同一个时间戳创建独立只读快照，读取单字节 `08`。读取不会把代次键加入写事务的缓冲区。键缺失代表初始代次 0，非法值和未发布的导入仍须拒绝。
2. 事务从读取代次前就开始计时，代次读取慢时，事务在首次加锁前存续更久。准入出错时显式回滚空事务。跨键批次若因键重叠直接拆分，仍单独取时准入，无需为整批创建事务。
3. 冲突重试须确认回滚，重新开始事务并重新加锁，但保留最初的代次。[拆批](../src/storage/cross.rs)继承整批的代次，[清理](../src/storage/sweep.rs)继承筛选候选时的代次。基础锁齐后，[复核](../src/storage/recovery.rs)仍读新快照。业务时间与恢复检查分开，需要补锁的操作在最后一次相关等待后判断 TTL。

## 定向验证

- **取时与读代次之间完成导入。** 暂停首次读取，导入新值后放行。旧请求按开始时间戳看到原代次，锁后发现代次变化并拒绝。若此处重新取时，会把旧请求当作新代次的请求。
- **冲突重试与拆批。** 三键 `MSET` 取到加锁时间戳后插入恢复，第一次冲突，重试一次后拒绝，无部分写入。跨键批次分别在准入后、冷条带拆批前插入恢复，两名成员均拒绝。单键与三键用例校验导入结果后，重新发起的新请求均成功。
- **恢复未发布。** 导入校验完成但尚未发布时，写请求只取一次时间，回滚空事务，没有加锁或提交。另通过 [P40 恢复隔离](../tests/p40_restore.py)和[回执检查](../tests/p40_admission.py)。
- **过期、清理及入口互读。** 持锁期间过期的递增从 1 开始。[集合补锁](../tests/p6_lifecycle.py)时排除集合过期，差集重新计算。清理跳过已被覆盖的旧值，代次不匹配时明确拒绝。[两入口互读](../tests/v1_p1.py)、交接、跨键提交和冷条带拆批检查通过。
- Rust 默认测试通过 34 项、忽略 27 项，全部特性开启时通过 37 项、忽略 31 项。格式、Clippy 和单独启用复用开关的编译检查通过。依赖隔离集群的上述用例单独执行，本轮未跑全量存储回归。

## 复现

2026-12-30，基于 `842c9bc`，测试代码树 `f359cad219104d5cc06486bfd5b0db0bc1decc9d`，不含本轮报告和主仓计划、架构及设计文档。Rust 1.100.1、Python 3.14.6、Valkey 9.1.0、PD 和 TiKV 8.5.2。准备 [P3 工具链](p3-cost.md#如何复现)。故障注入构建只在临时实例使用。

```sh
set -e
unset BIFROST_MODULE BIFROST_TEST_PD BIFROST_TEST_GATE BIFROST_TEST_DIR CARGO_TARGET_DIR PYTHONOPTIMIZE
features=bench-metrics,fault-injection
cargo build --locked --lib --bin bifrost-ctl --bin bifrost-resp --features "$features"
python3 tests/v1_p3_timestamps.py
features="$features,reuse-admission-ts"
cargo build --locked --lib --bin bifrost-ctl --bin bifrost-resp --features "$features"
python3 tests/v1_p3_timestamps.py --reuse
for gate in cross_admitted cross_split
do
    dir=$(mktemp -d)
    BIFROST_TEST_GATE="$gate" BIFROST_TEST_DIR="$dir" python3 tests/stack.py --split \
        cargo test --locked --features "$features" --lib restore_after_group_admission -- --ignored
    test -f "$dir/resume"
    rm "$dir/reached" "$dir/resume"
    rmdir "$dir"
done
for name in blocked_increment_observes_expiration_after_lock_acquisition \
    stale_cleanup_waits_for_overwrite_and_checks_authority \
    cross_commit_preserves_lane_order_ttl_cache_and_versions \
    cold_stripe_and_invalid_values_do_not_poison_neighbors
do
    python3 tests/stack.py --split cargo test --locked --features "$features" --lib "$name" -- --ignored
done
python3 tests/p40_admission.py
python3 tests/p6_lifecycle.py
python3 tests/p40_restore.py
python3 tests/v1_p1.py
```

本机同级目录 `../bifrost-v1-p3.3-842c9bc/` 保存基线、补丁及日志。最终计数和交错检查见 `logs/sdk_fixed.log`，早期仅看 PD 的记录见 `logs/matched.log`。下一步可沿用现有编码比较不同布局下的提交成本。改变数据布局前，需确认实际负载对提交延迟敏感。
