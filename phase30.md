# P30 封存前对账

## P30.0 负对照

基线 `bb2306d`。在本节对应的提交运行 `python3 tests/p30_preflight.py`。两套临时业务 TiKV、一套独立目标控制 TiKV 和 SQLite，第一笔已汇总，第二笔在新增成员后部分投递。恢复后只把 SQLite 实际积分从 25 改成 12。标记未动，原始收件凭据、每条 preview 和旧版 plan 均通过。旧组全为 retired28、新组全为 active 后才报错，证明存在过晚发现损坏的窗口。后续版本将该用例改为要求在封存前拒绝。

## P30.1～P30.4 只读预检与审批

[只读视图](clients/python/bifrost_preflight.py) 固定每条已验证的真实历史、模式、末端和现场标记，不开放 edit。复用 P25 逐笔检查，在退出、未投递、部分投递和汇总之间保留原始区别。另按完成顺序从空命名空间重算各源端业务值，核实生产者的汇总目标。按完整键排序，比较业务队列和 SQLite 本命名空间的全部逻辑值，包括未处理任务、收件与封存凭据。单独核对 DS18，排除恢复后应当改变的位置、V1 和代次。要求租约到期后再规划，避免审批期间数据因 TTL 自行变化。结束时复查实际标记和控制末端。

[切换协议](clients/python/bifrost_failover.py) 的 D30 绑定 B25、完整核验摘要、两侧身份、位置和换代方案。plan、status、每次 fence、每次 activate 前及激活后都要重新检查。先封存同一个旧生产者，防止调用者以相反顺序封存出两个不同决定。F28 仍须从原始控制端逐一验证历史和实际末端。目标按源数据集排序，生产者最后激活，保留最终 active 状态全组 check。旧 D28 不能授权该流程，旧版本已部分切换的部署不要中途更换工具。

预检依赖可信的独占数据集、外部停写与旧端隔离。不能把跨库读取视为事务，禁止在最后一次检查与提交间修改文件、切换配置或写数据。原业务与控制必须仍可读。诊断失败时维持隔离，不允许通过重做审批绕过损坏。

## P30.5～P30.7 操作与故障查证

按 [P28](phase28.md) 准备配置、B25、V9 和 C19。更新所有工具，维持两端业务停写和外部隔离。对照独立最新 PIN、审核原始报告、目标清单和 audit 下的命名空间摘要、事件数量及未汇总数。分别保存命令的成功输出，失败时不要覆盖旧材料。

```bash
dr=(python3 clients/python/bifrost_dr.py recovery.json)
"${dr[@]}" plan "$PIN" > move.json
# 外部批准后设置 APPROVAL
args=("$PIN" move.json --approval "$APPROVAL")
"${dr[@]}" status "${args[@]}"
"${dr[@]}" fence "${args[@]}" > fenced.json
"${dr[@]}" status "${args[@]}"
"${dr[@]}" activate "${args[@]}" --receipt fenced.json
```

status 是只读诊断，返回原端与目标各自状态及复核结果。出现 Isolated 时检查 reason。断连时先保全所有客户端日志，按 [P19](phase19.md) 查询 control-pending 与 control-result，实际标记写按原请求 ID 查 BR.RESULT 和计划后继。UNKNOWN、断连和 MISSING 均不授权重放。用同一 D30 核实全组后，只允许补齐未完成的元数据步骤。未开始轮换且部分或全部原端已封存时可用同一 fence 确认 F28，开始轮换后须保留原 F28，只能接续 activate。任何原端无法核实时保持隔离。最终报告通过前不得开放工作进程。
