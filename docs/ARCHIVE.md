# V1.0 拆分与归档索引

2026-12-28，Bifrost 将发布范围收敛为基于 TiKV 的 Valkey/Redis 兼容持久化存储。今后以 [V1.0 开发计划](../ROADMAP.md)为准。

| 资料 | 位置 |
| --- | --- |
| 拆分前完整版本 | 原仓库附注标签 `archive/pre-v1-split`，指向 [6cfe1c8b9472914719d2a1d05d49aa93f681a96f](https://github.com/lostpigxx/valkey-bifrost/tree/6cfe1c8b9472914719d2a1d05d49aa93f681a96f) |
| 业务中间件 | [Bifrost Relay](https://github.com/lostpigxx/bifrost-relay/tree/8e8f2a144ffc3b3a42aaa12bcedde1164863b6d2)，独立私有仓库，冻结维护，访问需授权 |
| 历史验收与停止现场 | [P40～P44 阶段总结](https://github.com/lostpigxx/valkey-bifrost/blob/6cfe1c8b9472914719d2a1d05d49aa93f681a96f/plan-p40-p44.md) · [P43 记录](https://github.com/lostpigxx/valkey-bifrost/blob/6cfe1c8b9472914719d2a1d05d49aa93f681a96f/phase43.md) |
| 存储设计与验证 | [当前设计索引](../design.md) · [存储恢复](operations/recovery.md) |

## 历史实验

附注标签 [`archive/experiments-9abab52`](https://github.com/lostpigxx/valkey-bifrost/tree/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495) 固定了实验资料移出主线前的完整目录。下列链接均指向该提交，保留当时的命令说明、实验依赖和相对路径。历史测量不作为 V1.0 的性能基线或验收结论。

| 内容 | 归档入口 |
| --- | --- |
| 初版评审和原型 | [可行性分析](https://github.com/lostpigxx/valkey-bifrost/blob/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/feasibility.md) · [原型设计](https://github.com/lostpigxx/valkey-bifrost/blob/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/design.md) · [原架构与实验分析](https://github.com/lostpigxx/valkey-bifrost/blob/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/architecture.md) |
| 阶段记录 | [P3～P14](https://github.com/lostpigxx/valkey-bifrost/tree/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/docs/history) |
| 性能报告 | [基线](https://github.com/lostpigxx/valkey-bifrost/blob/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/performance-baseline.md) · [优化对照](https://github.com/lostpigxx/valkey-bifrost/blob/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/performance.md) · [跨键合批](https://github.com/lostpigxx/valkey-bifrost/blob/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/cross-performance.md) |
| 原始数据和复现实验 | [基础 CSV](https://github.com/lostpigxx/valkey-bifrost/blob/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/benchmarks.csv) · [跨键 CSV](https://github.com/lostpigxx/valkey-bifrost/blob/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/cross-benchmarks.csv) · [写入优化、Region 布局和脚本](https://github.com/lostpigxx/valkey-bifrost/tree/9abab52b470ebd7bf3f4aee5ca5b3f5f9adf3495/experiments) |

本次移出的 66 个文件另存于仓库外的 `bifrost-archive-9abab52/experiments.tar.gz`。同目录的 `bifrost.bundle` 可恢复该提交和完整历史，`local-evidence.tar.gz` 仅在本机保管，包含未入库的日志、脚本和环境配置。使用 `SHA256SUMS` 核对离线包。

旧分支 `phase4-correctness-8c58187` 已删除。其[末次提交](https://github.com/lostpigxx/valkey-bifrost/commit/8c581878c678f2f4566db47e90238015b1d6c0f0)已合入主线，可从两个归档标签追溯。

## 拆分边界

- Relay 接收了业务队列、发件箱与收件箱、投递、订阅、控制账本、审批、历史重建、业务对账、相关脚本和验收记录。按路径提取 Git 历史后提交 ID 有变化，追溯旧版使用上方原始标签。
- 主仓库保留 Rust 模块、TiKV 客户端、维护工具、通用 Python 客户端和存储验证辅助代码。首次拆分时保留的 P20 标记和版本适配已从开发主线移除。Relay 复现使用拆分前的完整版本。
- 混合用例分别保留。Relay 保存原始脚本。主仓库单独验证版本回执、PD 选主、分区、快照、在途写入、WAL、容量与 GC，去掉业务流程依赖。历史 11-15 参数更新为 11-14，P20 已归档，其余组号沿用原编号。主线 P43 只执行存储部分。

## 开发版本的边界

V1.0 按全新部署设计。下方工作树只供还原历史实验环境，归档中的格式、命令与升级说明不约束主线。不要在同一数据目录中混用归档版本和主线构建。

## 证据边界与复原

旧 P3～P39 的 33 套曾在本机通过。旧 P40～P42 有专项记录。P43 完成前两档长历史重建，最大档最后完整记录为 127/128 页。P44 未运行。此次拆分未执行新测试。旧结果不能证明任一新仓库已经验收。

在完整克隆中按需选择一个标签，创建独立、固定版本的工作树。不要用旧版本直接操作现有数据。

```sh
git worktree add --detach ../bifrost-experiments refs/tags/archive/experiments-9abab52
git worktree add --detach ../bifrost-pre-v1 refs/tags/archive/pre-v1-split
```

另行离线保管完整 Git Bundle、P43 日志压缩包与 SHA-256 清单。日志包含运行标识和主机信息，未纳入仓库。源码归档不包含临时 TiKV 数据库，也不能替代生产数据备份。
