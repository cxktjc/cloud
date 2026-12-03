# 一次性清空Trade本地仓位记录

用户明确选择只清空Trade本地仓位，交易所仓位保留，其他不变。
新增 `scripts.clear_trade_positions`；本次仅实现和测试命令，没有在生产账本执行。

## 使用

先停止Trade（Signal可继续运行），更新代码后从v2目录执行：

```bash
cd /opt/v9711-live/cloud/ws_direct_v2
# 预览：打印待清空的本地仓位及数量。
/opt/v9711-live/cloud/.venv/bin/python -B -m scripts.clear_trade_positions

# 执行一次：自动备份，清空本地 owned_positions。
/opt/v9711-live/cloud/.venv/bin/python -B -m scripts.clear_trade_positions --apply
```

完成后按原命令启动Trade；不要把维护命令加进服务启动配置。`--paper` 仅用于独立paper_state。

## 范围

- 仅把当前有效执行账本的 `state.owned_positions` 改为 `{}`，不记一次虚构平仓或盈亏。
- 不连接交易所，不买卖、不撤单；交易所实际仓位仍存在，清除的本地记录不再用于管理它们。
- 余额、初始权益、已实现收益历史、tracked_orders、精确intents、退出锁、冷却、旧清理记录保留。
- Signal文件、行情、账户流和execution_feedback.json不修改；反馈由Trade重启后按账本重新生成。
- 原有挂单和交易规则继续生效；后续成交或正常补挂仍可能产生新的本地仓位，不承诺永久空仓。

命令执行时取得Trade同一个 `trade.lock`；Trade仍在运行时拒绝执行，避免并发覆盖。
预览不取得锁、不创建目录或备份，允许查看运行中的账本；实际执行会在锁内重新读取。
若存在未完成迁移/导入标记，先完成对应操作；损坏或不支持的账本直接报错，不用空白账本替代。

支持普通两文件、完整bundle、双dispatch槽及增量journal。
读取当前有效快照而非旧seed，原子替换一份完整账本；canonical intents保留，旧journal/dispatch文件不删除。
新快照不再指向旧存储，所以重启不会从旧存储恢复刚清除的仓位。

执行前在 `var/state/execution_backups/clear_trade_positions_<ID>/` 保存原始ledger、intents、
存在的dispatch/journal文件以及带SHA256和被移除仓位的manifest。输出 `backup` 给出具体路径。
已经为空时不改账本，也不创建重复备份。

需撤销时先停止Trade，核对输出的backup目录，再还原其中execution_ledger.json及所有配套dispatch/journal文件；
备份内execution_intents.json也可原样还原。不要用更早备份覆盖维护命令之后已经产生的新成交或记账。

## 验证

测试在临时目录验证：预览完全只读；只改变owned_positions；其他文件逐字节一致；
备份内容和校验值；重复执行幂等；运行中Trade锁冲突；损坏账本及未完成操作拒绝；
备份/原子写入失败保持原账本；双槽和增量journal中较新的余额及精确intents不丢失；重载后仓位为空。

命令：`D:\program\python.exe -B -m unittest tests.test_clear_trade_positions tests.test_manual_sync tests.test_journal_v12 tests.test_dispatch_slots_v11`。
62项通过；脚本及测试通过py_compile，git diff --check通过。所有写入和模拟故障均发生在临时目录。
