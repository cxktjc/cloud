# 换单阻塞隔离、普通单严格截止：v44

基线 `a32d446`，新运行标识 `20261211-dual-rotation-isolation-strict-deadline-v44`。
仅本地工程修复、临时账本与mock交易所测试，没有访问账户、实盘下单或部署。

## KITE片段能够证明什么

- 原入场bar为12:33至12:36。12:35:31.111已接收bookTicker触价0.108，低于原限价约0.1092511。
- 12:35:31.112首次容量快照为8个有效普通组、14张委托、实际持仓0；名额满不等于持仓满。
- 直到12:36:00.041登记、12:36:00.084发送，随后以`order_bar_expired`撤单。
- 日志明确分开初次检查排队3.997ms、机会保留等待28,921.798ms、最后检查至发送47.268ms。
  最终依据报价至发送仍为120.563ms，不能把它描述成已经满足100ms要求。
- 片段缺少当时各旧组ACK、UNKNOWN、待撤状态、完整报价和撤单时间线；无法证明整段28.9秒
  全部来自某个特定旧组、CPU抢占或行情丢失，也不伪造这笔历史行情的完整重放结果。

## 已定位并修复的代码路径

### 1. 旧组阻塞不再扩散到整池

原`_dual_admission_ceiling`只要发现任意普通组未ACK、UNKNOWN或待撤，就提前返回，
即使其他组均已接单、零成交、有报价且可替换，也不会比较；第一个缺报价的旧组同样提前中断比较。
满8组时还会退化成泛化的`pending_groups_full`，难以解释究竟哪一个旧组阻塞。

现在逐组排除不安全旧组，继续在其他健康组里按原规则选最远组；缺价不猜价、未知不假定撤单，
原组和全部CID继续占它应占的普通或待撤名额。若所有组均受阻，明确记录
`no_rotatable_incumbent`及最多8个旧组的`ack_pending/outcome_unknown/cancel_pending/quote_unavailable`。
没有足够距离改善仍拒绝，不使用过去触价绕过当前距离换单比较。

仍为至少4组起换、普通8组＋待撤8组、独立补挂3张；保留15秒最短挂单及回包后1.5秒串行撤单。
普通空位按现有NEW/配对1.85%、BASE-only 2.45%首次准入；没有增加名额或修改价格参数。
实际持仓缺估值、4腿/3倍、已成交/部分成交/退出锁等风控没有放开。

### 2. 普通单准入、发送和撤单使用同一个截止时间

之前dual普通准入和发送允许`ENTRY_BAR_ADMISSION_GRACE_MS`（默认10秒），
但普通到期撤单不带宽限，导致越过原bar后仍能新发普通单、随即因原bar结束撤单。

现在普通计划、机会证据、普通定时重试、worker门禁、独立BASE发送及双腿batch最终检查，
均要求`bar_open <= now < bar_open + BAR_MS`。在报价检查或batch报价日志期间跨过边界也不能继续发送。
没有修改全局宽限配置或legacy DirectTrade规则；单单已有的原bar严格检查也继续保留。

确定未发送且原因是`entry_bar_ended_at_send`的普通单，释放未发送身份后不恢复旧换单预留，
不设置250ms的普通重试等待，也不让旧机会反复尝试；保留`retry=True/retry_after=0`，
以免这个普通单的未发送结果封锁后来确认、尚未到原退出期限的独立Signal补挂。
这不是给到期BASE续命：BASE已经到原退出时刻时不能补挂，未知/已发送CID不借此重发。

### 3. 保存有界阻塞证据，不重新计算整段历史

已有的首次计划/原因快照补充每个订单当时的接单确认、未知结果、换单待撤、撤单请求、
最近状态及撤单原因；面板直接展示快照。距离判断可展示被排除的旧组及原因。
旧快照缺这些字段时兼容显示；不把后来内存状态填进过去快照。
没有新增线程、全市场扫描、逐帧日志或逐帧落盘，最多比较原8个有效普通组。
恢复健康组比较会做原先被错误短路的必要工作，不能声称绝对零新增CPU成本。

## 测试

- 新增`tests/test_rotation_blocker_isolation.py`20项：UNKNOWN、未ACK、普通待撤、缺报价逐组隔离；
  全部受阻不猜价且保留CID；保留触价邮箱进入真实owner换单；独立BASE在满池时替换健康旧组；
  owner/worker/机会邮箱严格截止；报价工作或batch日志跨bar不发送；过期普通单不留普通重试票据；
  确认且未到期的NEW目标在过期未发送普通单之后仍能按独立补挂真实mock发送；
  首次快照不可被后续订单状态改写，阻塞展示最多8组。
- 两项原“一个组缺价/UNKNOWN就应阻止全池换单”的测试更新为新逐组规则，仍不允许选择那个组，
  未跳过这些测试或用价格猜测绕过它们。
- 扩大回归32个相关文件：577项通过、9项失败，29.04秒（最后两项发送边界测试在此后加入）。
  最后变更batch检查位置后，新增20项加batch/首次准入/独立补挂专项合计66项再次全部通过，3.85秒。
- 9项失败用`verify_rotation_baseline.py`加载基线`a32d446`的全部本次改动生产模块重跑，
  同样9项失败：旧报价年龄/来源/有效性/恢复规则断言，以及旧面板skip和WS诊断字符串断言。
  **不宣称全库测试全部通过，也不为了这些旧断言回改本次无关的行情规则。**
- 未触碰其他已有dirty测试和未跟踪的行情压测脚本。

输出在忽略目录`var/validation_v2/`：`rotation_v44_regression.xml`、
`rotation_v44_baseline.json/xml`、`rotation_v44_final_guards.xml`、`rotation_v44_cpu_bounds.json`。

局部CPU边界检查：256币对、8组普通＋8组待撤、240个候选保留三源证据；模拟60轮15.6秒，
满待撤时机会认领0次、保留240个，60轮本机wall约0.179ms。CPU计时分辨率读数0不代表绝对零CPU。
三源证据选报2000次，平均wall约26.081微秒，每次仅验证1个最佳合法帧。
这是离线边界检查，不是28Mb/s网络压测、7小时RSS验收或实盘最大延迟保证。

## 重跑与上线核对

在`ws_direct_v2`下使用PowerShell：

```powershell
& 'D:\program\python.exe' -B -m pytest -q -p no:cacheprovider tests/test_rotation_blocker_isolation.py tests/test_dual_rotation.py tests/test_dual_batch.py tests/test_dual_vacancy_send_policy.py tests/test_bounded_rotation.py tests/test_rotation_reentry.py
& 'D:\program\python.exe' -B tests/verify_rotation_baseline.py --current var/validation_v2/rotation_v44_regression.xml --revision a32d446 --output var/validation_v2/rotation_v44_baseline.json
```

更新后只需重启Trade，Signal和行情机不变；本地修改不等于已部署。
下一笔仍被阻塞时，应同时查看“距离判断/不参与换单的旧组”、8/8待撤额度、
首次占用快照的接单/未知/待撤状态，以及实际换单和撤单日志。
保留时间、真实容量和缺报价仍可能形成合法等待；本次修复消除错误的全池短路和过期普通迟发，
不能保证所有Signal目标必然成交。
