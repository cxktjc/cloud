# 2026-12-03 单腿容量等待记录修复

现场同币同bar每隔数毫秒出现 `dual capacity waiter added ... waiters=1`。
该日志表示本地容量等待表登记，不是交易所发单、撤单或WS重新订阅。
它仅在预留检查返回 `position_slots_full` 时加入，表示4个实际持仓/退出锁名额已满。

## 原因和修改

`DualTrade._admit_symbol()` 的单腿分支在预留失败时加入等待表，但在循环末尾无条件
`pop(symbol)`，即使本轮没有登记任何订单。因此下一条行情再次登记并打印同一条日志，
还会丢掉容量释放后主动重试所需的记录。双腿整体预留失败会提前返回，不经过这处pop。

现在仅当 `entries` 非空、确实已登记订单时移除等待项。连续等待期间复用同一记录和
release_seq，不反复增删或写INFO；不是对日志增加节流来掩盖状态丢失。
原有信号撤回、信号失效、bar变化/到期的清理及新鲜报价、账户、容量、精度检查保持。
不改变4腿、8组普通挂单、独立3张补挂、3倍实际持仓敞口或撤单节奏。

## 验证

新增回归在4个退出锁占满时连续处理20次BASE单腿行情：

- 修改前失败，added日志20次；修改后1次，等待表仍有1个候选，实际登记和发单均为0。
- 释放一个名额后，在没有新行情的条件下重试，登记/模拟发送1次BASE订单，等待项移除。
- 再次运行重试和新行情，模拟发送次数仍为1。

命令：`D:\program\python.exe -B -m unittest tests.test_dual_trade tests.test_dual_reservation_evidence tests.test_dual_rotation tests.test_dual_capacity_follow`。
92项通过，8.835秒；修改模块和测试通过py_compile。未运行真实订单或部署服务。

该修复消除已复现的日志写入和等待表增删；没有据此量化服务器CPU或整体行情延迟收益。
