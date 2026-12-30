# V1-P3.2 GET 合并读取恢复代次

**保留合读候选，默认继续分读。** 在 [P3](p3-cost.md) 采用的双 Region 布局中，关闭缓存时，模块和独立入口每次 GET 都少观察到一条 TiKV 消息。缓存命中时消息数没有下降。遇锁时合读多一次尝试，是否值得启用还取决于实际布局、缓存命中率和遇锁频率。本轮没有跑压测，未测量延迟或吞吐。

## 固定操作对照

每种配置使用全新的本机单副本 TiKV，先读一次预热，再对同一键执行一次 GET。比较调用前后 TiKV 的 `tikv_grpc_resource_group_total` 增量。用模块的 `cache_hits` 确认命中，独立 Rust 入口关闭缓存。每格为分读 → 合读。

| 布局 | 模块无缓存 | 模块缓存命中 | 独立入口 |
| --- | ---: | ---: | ---: |
| 单 Region | 2 → 1 | 2 → 1 | 2 → 1 |
| 在 02 切分 | 3 → 2 | 2 → 2 | 3 → 2 |
| 在 02 和 08 切分 | 3 → 3 | 2 → 2 | 3 → 3 |

双区下，授权条带 `01` 在左区，数据 `02` 和恢复代次 `08` 在右区。无缓存时可把数据和代次合并到右区的一次请求。缓存命中时只需要授权条带和代次，两个区仍各收一次请求。代次独占第三区时，无缓存的 GET 需要访问三个区。一次 BatchGet 会按 Region 分发，消息数不等于串行等待次数。

采样键已有授权条带，读数不包含冷条带补查槽根、缓存未命中的后续取值、重新路由或清锁。不能直接把上表换算成应用延迟改善比例。

## 读到什么才可以返回

1. [读批次](../src/reads.rs)先封闭成员、去重，再向 PD 获取一次时间戳。开启 `batch-get-incarnation` 后，只有纯 GET 批次尝试合读。混合批次、版本读、扫描和维护工具保留原路径。每批至多 16 个请求，最多 8 批并行，限制不变。
2. [合读](../src/storage/recovery.rs)在原快照把单字节 `08` 加入首批键。合读成功后先取出并校验代次，再交付业务视图。缺失表示初始代次 0，已存的 0、非法格式和导入中标记均拒绝。通过授权、版本及 TTL 检查后才能返回结果，缓存继续按恢复代次隔离。
3. 首次合读关闭自动清锁。遇到明确的锁错误，丢弃本次结果，在**同一时间戳**重新按先代次、后业务的顺序读。代次键使用普通快照，业务键沿用 `point_cleanup` 配置。若发生其他错误，只在同一时间戳复查代次以保留隔离错误的优先级，不返回部分值，也不把读取失败解释为空。
4. 两种构建共用的 [TiKV SDK](../vendor/tikv-client/src/store/errors.rs) 现在同时提取 BatchGet 的整批错误和逐键错误。否则在整批出错且键值列表为空时，可能误判代次或业务键缺失。

## 验证与局限

- [固定操作与故障检查](../tests/v1_p3_reads.py)覆盖二进制值、负缓存、空值、删除和交接后的读权撤销。让主键已提交、数据次级键仍有锁，分别验证整区清理和按键清理。另一用例暂停遇锁回退，在此期间覆盖数据，暂停的 GET 读到旧值，下一次 GET 读到新值。
- [恢复代次锁检查](../src/storage/recovery.rs)留下已提交但尚未清理的代次次级锁，确认首次合读要求回退，随后读到代次 42，业务锁清理计数保持为零。另验证全零代次及非法标记均拒绝。
- [P40 恢复隔离](../tests/p40_restore.py)在导入中及校验后尚未发布的两个时点检查缓存开启和关闭的 GET，均拒绝返回值。发布后两者均读到 42，迟到的旧填充没有污染新缓存。[P1 互读](p1-entry.md)和 16 个最大值的满批读取检查通过。
- 格式和 Clippy 检查通过。默认 Rust 测试通过 34 项、忽略 27 项，全部特性开启时通过 37 项、忽略 31 项。上述两个依赖隔离 TiKV 的 Rust 用例单独执行。SDK 未附完整上游测试依赖，在临时副本排除无关测试模块，单独运行原样的整批与逐键错误提取单测。未重跑全量存储回归。

## 复现

2026-12-30，基于 `9646114`，测试代码树 `93594f693016e053533997b5ecab4777b84b1494`，不含本轮报告和计划文档。Rust 1.100.1、Python 3.14.6、Valkey 9.1.0、PD 与 TiKV 8.5.2。准备 [P3 工具链](p3-cost.md#如何复现)。两份调试构建仅改变合读开关，均关闭 P3.1 合锁。故障注入只用于临时实例。

```sh
unset BIFROST_MODULE BIFROST_TEST_PD BIFROST_TEST_GATE BIFROST_TEST_DIR CARGO_TARGET_DIR PYTHONOPTIMIZE
features=bench-metrics,fault-injection
cargo build --locked --lib --bin bifrost-ctl --bin bifrost-resp --features "$features"
python3 tests/v1_p3_reads.py
features="$features,batch-get-incarnation"
cargo build --locked --lib --bin bifrost-ctl --bin bifrost-resp --features "$features"
python3 tests/v1_p3_reads.py --races
python3 tests/stack.py --split cargo test --locked --features "$features" --lib locked_incarnation_is_checked_before_publishing_the_batch -- --ignored
python3 tests/stack.py --split cargo test --locked --features "$features" --lib read_batches_cover_full_values_and_do_not_reuse_a_pre_write_snapshot -- --ignored
python3 tests/v1_p1.py
python3 tests/p40_restore.py
```

本机同级目录 `../bifrost-v1-p3.2-9646114/` 保存基线、补丁和日志。固定操作与故障检查见 `logs/focused.log`。下一步将写入时间戳复用单独评估，合读保持默认关闭。
