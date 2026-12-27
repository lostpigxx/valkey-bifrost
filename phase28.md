# P28 多集群冷恢复与原部署隔离

适用于受保护的 P24/P25 生产者及全部曾生效的成员。旧部署由原始可信控制库管理，新部署使用独立 TiKV 控制库。整个切换过程都必须停写，另行隔离旧端业务入口。原控制端须可访问，才能核实旧写入权已撤销。旧端无法确认、部分数据集遗失或最新独立摘要丢失时不允许强制接管。

当前工具使用 [P30 封存前完整核验与中断查证](phase30.md)，须等待租约到期并重新生成 D30 审批。

## 准备备份

1. 保留每条历史路由的源、目标、控制和客户端日志。停止接收新请求，处理 P18/P19 未决项。保留已确认消费但未汇总的状态。通过 P25 的 `check --all` 生成 `report.json`。
2. 立即冻结所有路由，逐一用 P19 checkpoint 生成 C19，保留 V9 物理导出和 SQLite 一致性备份。对账之后有任何其他提交就重新开始。相同名称重新加入使用不同的数据集 ID。将每份 C19 及每份 SQLite 目标文件按该流的**源数据集 ID** 关联。独立保存 P26 的专用重建流及未激活的加入请求，这些流没有隐式并入 P24 历史成员表。
3. 准备恢复配置，文件名相对于该配置。下面的 S0、S1 代表真实的源数据集十六进制。可用报告中 producer 的第 5 项和 members 的各键。源端与新端使用各自的 P19 配置和独立本地日志。P22 原控制库须在冻结期间先完整恢复在线表，或通过 Python 函数传入 ArchiveLedger 适配器。

```json
{
  "manifest": "frozen.b25",
  "report": "report.json",
  "business": "data.v9",
  "controls": {"S0": "producer.c19", "S1": "member.c19"},
  "sqlite": {"S1": "target.sqlite"},
  "old": ["original/producer.json", "original/member.json"],
  "new": ["restore/producer.json", "restore/member.json"]
}
```

执行 [恢复工具](clients/python/bifrost_dr.py) 的 seal。清单以独占方式生成，将输出 pin 存入独立可信位置。不要从一份待恢复的旧清单重新推断最新 pin。

```bash
dr=(python3 clients/python/bifrost_dr.py recovery.json)
"${dr[@]}" seal
"${dr[@]}" verify "$PIN"
```

## 迁移、批准和恢复

1. verify 通过后，用全新 PD/TiKV 恢复并校验 V9。将 SQLite 备份恢复到新位置。按 [P19 恢复手册](phase19.md) 将全部控制历史安装到目标共享控制集群。核对清单中的每份 C19 摘要。保持所有工作节点离线，禁止单独启动轮换。
2. 运行以下 plan。检查所有新旧数据集和控制库、存储位置、代次及计划摘要。外部停写和入口隔离到位后，设置 APPROVAL 为批准的 plan 输出中的 approval。该摘要只证明输入一致。批准人必须有权永久封存旧部署。
3. fence 逐条把原冻结控制库置为 retired28。中断后先查证独立日志及原始请求，再沿用同一份计划核实已完成部分。全组完成后保存 F28 回执。封存不可撤销，不能把旧配置改回 active。
4. activate 要求独立的旧控制库仍能证明 F28 中每个末端，逐条重查目标控制历史和存储标记。先切成员，最后切生产者。中断时保留原计划与回执，查证后只允许继续该计划。若已经部分激活，不要重做 plan 或从另一份快照启动。最后比对新旧每项历史责任、成员、原始头和目标余额，核对报告通过后才可接入新流量。

```bash
"${dr[@]}" plan "$PIN" > move.json
"${dr[@]}" fence "$PIN" move.json --approval "$APPROVAL" > fenced.json
"${dr[@]}" activate "$PIN" move.json --approval "$APPROVAL" --receipt fenced.json
```

若输出错误，单独保留已成功的文件，不要覆盖审批材料。旧控制历史不一致、目标已有业务流量、混入旧回执、缺失成员或安装位置不符均需隔离调查。没有跨集群原子切换，部分切换时要靠外部停写。禁止未经本流程授权直接操作已恢复数据，受信写者与原始控制历史同时被替换不在保证内。

## P28.1 原部署封存、部分切换恢复与跨集群核对

[bash tests/phase28.sh](tests/phase28.sh) 通过。[演练](tests/p28_failover.py) 使用两套真实业务 PD/TiKV、一套独立的目标控制 PD/TiKV、原 SQLite 控制和单独恢复的 SQLite 目标。命令行完成封存清单与摘要核验。通过 SDK 检查遗漏成员、错误审批、原控制只封存一部分、旧句柄、旧轮换授权和截断回执。第二名订阅者的源标记已经提交、尚未写入控制记录时注入中断，目标分别为 active、changing、frozen，生产者保持冻结。沿用原批准继续成功，重复核对不增加代次。恢复两笔历史订单后余额 20、50、40。出现新流量后旧批准无法再次使用。演练限于单机临时进程，未验证多机同时断电。
