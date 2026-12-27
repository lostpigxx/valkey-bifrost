# P31 跨批历史重建

[P26](phase26.md) 的旧 R26 继续读写。超过 128 笔、整份完成记录过大或显式指定批量时，[重建工具](clients/python/bifrost_replay.py) 改用 R31。必须先升级全部工具，目标仍为独立的新数据集。原资格、退出记录、汇总和未完成责任不会转移到新流。

## 先固定选择，再分批登记

重建使用原目标实际入账顺序，包括已退出的历史身份。显式选择按给定顺序执行。按全份选择检查事件去重、版本、发布指纹、动作、跨批条件和整数范围，预检投影、意图和每条完成记录。根记录绑定源、新旧身份、批大小、事件数、批数和全序选择摘要。每批 1～128 个事件，按真实编码长度提前切分，单事件超界即拒绝。每个 B31 是独立的永久完成记录，绑定根和连续序号。全部登记并核对独立历史前不允许投递。

处理进度从新端投影、确认、目标收件、实际余额及独立控制历史还原。已入账和已投影序列必须分别是计划的连续前缀。重新打开时核对批数、位置、内容与完整选择。step 只推进一笔，batch 从当前断点推进至该批末尾。两者均核对发生过的全部投影和原始订单。确认过的事件不再入账。没有后台调度，批内没有跨事件事务。

## 使用方法

先按 [P26](phase26.md) 配置。以下两个命令的参数必须相同。将 plan 原始输出独立保存，核对内容、输入末端后设置 APPROVAL。也可用 `--selection selection.json` 替代 `--rebuild old.json`。

```bash
r=(python3 clients/python/bifrost_replay.py producer.json shadow.json)
"${r[@]}" plan --rebuild old.json --batch-size 64 > selection-plan.json
"${r[@]}" create --rebuild old.json --batch-size 64 --approval "$APPROVAL"
"${r[@]}" status
"${r[@]}" batch --plan "$PLAN"
```

用成功登记后输出的 plan 设置 PLAN，检查 batches、delivered、next 和 balances。每轮显式继续，next 为空即完成。原流后续新增不改变选择。若根已提交、登记中断，先用 P18/P19 查证原始请求，结算后执行以下命令。没有已证实的根不能靠 resume 新建。

```bash
"${r[@]}" resume selection-plan.json --approval "$APPROVAL"
```

投递期间中断后用 status 查证。未决的请求先隔离核对，不能凭 MISSING 或断连重发。confirmable 等租约过期后用原计划 step，仅补确认。pending 需显式核实原尝试并按 P26 处理。独立保留原计划和所有控制记录。大计划仍需在内存中核对全量历史，受可用资源、存储和备份上限约束。

## 本地验收

[边界和 CLI](tests/p31_bounds.py) 在真实 Valkey 内存后端通过。两条 140,000 字节结果按编码上限拆为两批，单条 300,000 字节结果无法编码为一页，在写入前拒绝。拒绝跨批重复、条件失败、次序篡改、跳页和错误批准，后续增加的原事件未进入已创建的选择。

[真实重建](tests/p31_rebuild.py) 在切分 TiKV 和 SQLite 通过。65 笔双事件发布共 130 个事件。首批登记丢回复，按实际原 ID 查到 committed 后结算。拒绝篡改、缺项和重复，按原文件接续。以目标入账顺序在第 128 笔覆盖为 5，第二批首笔加到 15 后中断。重开只补确认，再加到 25。全部 130 条独立结果逐笔比较，重复 batch 不改控制末端，原流 130 项汇总仍待处理。重开指重建客户端与日志读者，未模拟主机断电。复现用 [bash tests/phase31.sh](tests/phase31.sh)。
