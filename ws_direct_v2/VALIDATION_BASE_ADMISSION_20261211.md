# BASE未成交审计与换单恢复顺序：v45

基线`eba8e55`；新运行标识`20261211-dual-resume-before-admission-v45`。
仅本地代码、临时账本、离线mock交易所验证；没有账户操作、行情连接、部署或回测调参。

## 牛来USDT这段信息的边界

1. 原入场bar为12:42至12:45，信号限价0.0332613，实际下发限价0.03326。
   12:42:05.157的较低报价0.03427距信号限价约+3.0327%，超过BASE-only首次准入2.45%；
   对应最高首次准入报价约0.03407620185。即使7/8有空位，该次距离拒绝仍符合现有规则。
2. 12:44:05.505报价0.03405，距信号限价约+2.3712%，在2.45%内；登记、发送均发生在原bar内，
   触发行情至发送8.925ms、初次排队0.945ms。不能把两分钟前的首次拒绝误读为连续排队两分钟。
   在7/8配对旧组＋一个BASE-only候选的真实owner/mock单单发送路径复测了这两个价格阶段。
3. relay最近收报已过去16.05秒，但当时direct bookTicker收报距登记约1.492ms、源龄2.542ms，
   这笔实际使用的是新bookTicker报价。旧relay缓存年龄不是本机排队16秒的证据。
4. BASE原策略为下一根bar open退出，即12:45到期。Signal模型按已完成bar推进，
   在刚确认12:42的入场后，仍可能暂时把这条BASE列在模型持仓中；它的`exit_due_ms`
   已是12:45。不能因为这行“signal仍持仓”就把挂单期限延长到模型下一次完成bar更新。
5. 片段没有给出12:44:05.514发送后至实际撤单之间的逐笔价格/ask、成交队列和确切撤单时间，
   无法确定历史触价发生在挂单前还是挂单后，更不能据此承诺这笔修复后一定成交。
   ACK不是成交证明，bid/last触价也不保证排队中的限价单成交；没有擅自提高买入限价或延长BASE期限。

## 另外复现并修复的真实漏发隐患

持久化换单预留之后、两张旧单完整标记`rotation_retiring + cancel_requested`之前，
WS或机会邮箱可能先于维护恢复轮运行。旧代码的paired登记沿用
`ignore_pending_capacity=authorized_rotation`，可以先登记出第9个有效普通组，
随后发送门禁以`dual_entry_gate_changed`拒绝两张新单，留下普通重试等待。

在修改前实测：完全未标记和只标记一腿的两个恢复检查点，都出现发送尝试时有效组数`[9]`
及两张“request never sent”。这是可复现的工程隐患，但本片段不能证明牛来USDT曾撞上此恢复路径。

修复内容：

- WS/邮箱准入遇到需要恢复的预留，先恢复最多两张精确旧CID的待撤标记及原撤单计时，
  再核对原预留并计算有效容量。仍不等待撤单ACK，不当作撤单成功，不丢原CID。
- 只有换单前的可执行性预检能忽略待释放的普通名额；实际配对CID登记始终保留8组容量检查。
  若恢复后仍没有名额，记录`rotation_slot_unavailable`，在登记前结束，不能先形成第9组。
- 恢复撤单回包若揭示真实成交，撤销旧换单资格，本轮不继续用撤单前估值登记替换；真实成交如实记账。
- 已完整标记的预留不在每次报价比较中重复执行恢复工作；15秒挂单保留、响应后1.5秒串行撤单、
  8组普通＋8组待撤上限、4条实际腿及3倍敞口规则不变。

## 信息修正，不重复计算历史订单

- 首次计划/原因快照加入锚点腿/信号限价、实际价差、普通首次距离上限和距离是否通过。
  同计划同原因后续行情不重新建快照、不追加逐帧日志；测试断言重复失败仅读取一次报价历史快照。
- 远价拒绝保存本次`above_admission_range`，避免沿用同币此前换组比较的旧原因。
- BASE-only近价数及逐腿诊断使用真实2.45%规则，不再被面板写死的NEW 1.85%阈值误显示成远价。
  “距离通过”只代表距离条件，不表示已获得名额、换单或风控许可。
- 未成交明细遇到模型仍列持仓、但原退出期限已到的腿，直接展示原期限和“不可补挂过期腿”说明。
  不修改Signal模型持仓、收益、漏开总数或实际成交记录，也不回填过去缺失的价格。

## 测试与性能边界

- 新文件`tests/test_base_admission_audit.py`11项全部通过。
  覆盖7/8时3.03%拒绝及2.37%BASE空位准入、完全/部分标记恢复、机会邮箱、真实账本重启后的第一条WS，
  无法退组不登记第9组、撤单回报揭示成交撤回预留、已恢复预留不重复恢复、首次证据只计算一次，
  BASE诊断阈值以及过期模型BASE不补挂。
- 与距离换单、v44隔离、有界待撤四个核心文件合计100项通过，12.58秒。
- 33个相关文件扩大回归：590项通过、9项失败，29.17秒。
  9项用`verify_rotation_baseline.py`加载基线`eba8e55`全部本次改动生产模块重跑，同样全部失败：
  既有报价年龄/来源/有效性/恢复断言，以及既有面板skip和WS诊断字符串断言。
  没有新增回归失败，也没有把全库说成全通过或删除这些失败测试。
- 输出位于忽略目录`var/validation_v2/`：`base_admission_v45_focused.xml`、
  `base_admission_v45_regression.xml`、`base_admission_v45_baseline.json/xml`。
- 没有新增线程、轮询、全市场逐tick扫描、worker sleep或行情逐帧保存。
  恢复额外工作只在已有预留且其最多两张旧CID尚未完整标记时发生，正常已恢复预留走原比较。
  没有声称实盘延迟零增长、28Mb/s长期压测通过或零漏单保证。

```powershell
& 'D:\program\python.exe' -B -m pytest -q -p no:cacheprovider tests/test_base_admission_audit.py tests/test_dual_rotation.py tests/test_rotation_blocker_isolation.py tests/test_bounded_rotation.py
& 'D:\program\python.exe' -B tests/verify_rotation_baseline.py --current var/validation_v2/base_admission_v45_regression.xml --revision eba8e55 --output var/validation_v2/base_admission_v45_baseline.json
```

只改交易机，运行更新需重启Trade；Signal及行情机无需因此更新或重启。本地修改未自动推送或部署。
