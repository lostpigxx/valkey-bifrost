# 变更记录

## V1.0 开发中

### 2026-12-28　存储与业务中间件拆分

- 将队列、可靠消息、订阅、业务对账和业务恢复移至 Bifrost Relay。引用原有 Python 业务模块的应用需保留[冻结版本](docs/ARCHIVE.md)或单独接入 Relay。
- 保留存储命令、持久化格式、旧前缀保护和恢复代次。当前模块仍使用 BR.*，标准命令支持范围见[兼容说明](docs/compatibility.md)。
- 主仓库改用 18 组存储回归，拆分后尚未运行。旧的 38 套组合计划归档。

[开发计划](ROADMAP.md) · [升级与恢复](docs/operations/recovery.md)
