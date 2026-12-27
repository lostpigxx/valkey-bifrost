# P26 历史补发与订阅数据重建

已经发布的事件继续按 P24 保存原始责任。需要查询历史时使用 `bifrost_ops.py check --all`，恢复原投递时用原订阅身份。以下操作面向全新的独立数据集，不能撤销原消费、转移义务、补写原汇总或向原目标重复入账。

## 选择与重建

[Python 实现](clients/python/bifrost_replay.py) 支持两种计划。

- `plan(source, destination, items)` 接受按目标执行顺序排列的 `(eid, changes, result)`。可从旧名单以外选择要补发的事件，显式指定新的消费动作。只读取有实际原始发布凭据和独立历史的事件。
- `plan(source, destination, old=original)` 从已完整履约的原始身份重建。先证明原始投影、投递、收件凭据、目标值和完整义务集合相符，按目标入账的实际顺序生成动作。同名的新身份不能代替旧身份。不得带入自定义动作。

本阶段的每份 R26 计划包含 1～128 个不同事件。超过此范围或需要分批时使用 [P31](phase31.md)。按最初为空的独立命名空间检查动作条件及整数边界，逐项检查消息、意图和完成记录编码上限。整份计划自身也必须能编码为一条完成记录。超限直接拒绝，多份计划不能在同一目标叠加。目标源端须为 P20 保护队列，收件端可为受保护队列或 SQLite。

## 操作手册

先按 [P24](phase24.md#操作手册) 准备专用新流 `shadow.json`，完成 P18/P19 数据集登记。不要把它加入线上成员表。授权者先核对计划中的事件、版本、源记录摘要、变更、目标与历史身份，设置 APPROVAL。创建成功后从结果取 plan 字段设置 PLAN。

```bash
tool=clients/python/bifrost_replay.py
python3 "$tool" producer.json shadow.json plan --rebuild old.json
python3 "$tool" producer.json shadow.json create --rebuild old.json --approval "$APPROVAL"
python3 "$tool" producer.json shadow.json status
python3 "$tool" producer.json shadow.json step --plan "$PLAN"
```

选择性补发将两处 `--rebuild old.json` 换成 `--selection selection.json`。文件为有序 JSON 数组，每一项为事件 ID、消费动作和结果。二进制字段使用十六进制。以下示例中的 EVENT_HEX 需换成真实完整 ID。动作编码见 [B16](clients/python/bifrost_business.py)。

```json
[["EVENT_HEX", [["add", "73636f7265", 10, 0, 1000]], "00ff"]]
```

创建时把 R26 计划写入新流，审批绑定规划时控制末端。投影身份由计划摘要和原始事件 ID 决定。step 一次只处理第一个未完成事件。每步检查原事件、版本、投影、实际入账和历史顺序。next 为空表示完成，重复调用不产生新写入。后续原流的新增事件不会自动进入已创建的计划。

发生断连先对原始请求按 P18/P19 查证。未决的端不能继续。旧租约生效期间不得抢占。confirmable 只补确认，pending 需要先核实原尝试，等租约释放后显式传入 status 返回的 `--retire NONCE`。阻断旧尝试后，重新检查再决定是否执行下一步。不能据此保证不可查询的邮件等外部副作用只发生一次。

## P26.1 独立补发、按入账顺序重建和中断接续

[bash tests/phase26.sh](tests/phase26.sh) 通过。[补发测试](tests/p26_replay.py) 在内存与切分 TiKV 均验证登记丢回复、目标提交后丢回复、仅补确认、未决封存、重复事件、顺序篡改、条件不成立和原历史不变。原流先发布增量再发布赋值，实际先入账 5 再加 10，重建 SQLite 得 15。按发布顺序错误执行会得到 5。[CLI](tests/p26_cli.py) 两端均通过，验证错误审批、换代后旧句柄无效及新目标不推进原汇总。
