# P37 持久化和时间故障

运行 `bash tests/phase37.sh`。仅使用本机临时目录、私有数据库和测试进程。空间不足用单个 SQLite 库的 max_page_count 和受控错误注入，时间偏差只替换 SDK 分配请求 ID 的取时函数。没有改变系统时间、系统卷容量、挂载属性或其他进程。

## 备份步骤

停流后核对所有客户端日志、业务收件和控制末端。按 [P35](phase35.md) 冻结。SQLite 目标、控制文件及客户端日志各自使用一致备份，保留独立的来源位置和摘要。对未完成事务先查证。命令示例如下。

```bash
python3 clients/python/bifrost_durable.py live/inbox.sqlite media/inbox.sqlite
python3 clients/python/bifrost_durable.py live/writes.sqlite media/writes.sqlite
```

[导出工具](clients/python/bifrost_durable.py) 通过 SQLite backup 复制已提交 WAL，关闭临时目标的 WAL，执行完整性检查并同步文件，独占发布后同步目录。输出必须是新文件。在目标上保留原来的 WAL 或热日志会被拒绝。单独复制主文件可能得到完整但过期的数据库，演练中已提交的 10 在这种副本上完全缺失。完整性检查不能识别这一类回退，必须依赖独立末端和真实业务核对。SQLite FULL、文件同步及目录同步的保证仍取决于平台、文件系统和硬件。

C19、E18、B25、B36、分片和归档段均先在同目录构造和同步临时文件，再用独占硬链接发布。发布点代替可覆盖的 rename。同步目录后才报告完成。P22 段在 SQLite 回收前再次逐行核验。B25 增加 V9 长度、计数上限、CRC 以及 SQLite 独立文件和表结构校验。逻辑有效性仍须用 bifrost-ctl verify 与 P35 对账。命令报错时目标可能已存在，保持隔离，不得直接采用、覆盖或拼接残留临时文件。

客户端在发送前持久化原 ID、操作及授权元数据。写入结果与版本回执在同一事务结算。发送前日志只读时没有发包，提交后日志只读时保留未决，重新打开用原 ID 查得提交。旧日志副本没有该 ID，不得据此推断请求未发送。读回 MISSING、过期、UNKNOWN 或断连均不能单独证明失败。

## 本地结果

- [文件与事务](tests/p37_files.py) 验证真实 WAL、未提交写、旧副本、SQLITE_FULL 和 SQLITE_READONLY。对 C19、B25、E18、归档段分别注入短写、ENOSPC、EROFS 和目录 EIO，16 个失败均无虚假成功。另拒绝截断 V9 和 SQLite。对单文件与分片导出入口在写完、文件同步、名称发布、目录同步四个位置分别终止子进程，检查八个结果。分片具体内容和导入提交边界另见 [P36](phase36.md)。
- [时间与存储](tests/p37_time.py) 验证 SDK 前后偏移 25 小时、真实回执到期、旧租约迟到帧在第二次领取后发生冲突。暂停旧写者，另两笔停在预写和主键提交后，杀掉真实 TiKV 并从原目录重启。等待遗留锁过期，原 ID 分别为 MISSING、MISSING、COMMITTED，核实业务值后执行一笔独立的新写入。旧写者复活报 UNKNOWN，最终为 49、40、42，已过期键与旧 epoch 都无法复活。
- 本机进程退出和异常注入没有覆盖盘控缓存丢失、真实掉电、整机时间倒退或多机时钟偏差。旧写者场景中的两个 MISSING 均有独立的断点和现场状态证据，不能外推至任意丢回复。
