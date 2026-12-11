# dual_final 迁移说明

Current build: dual v50, `20261211-dual-reentry-recheck-feedback-v50`.
Post-cancel distance reentry freezes the live quote used for its rotation
comparison, not a different queued event. Missing/unqualified admission evidence
at the pre-transport check is a recoverable known-unsent gate, not a permanent
ordinary/follow rejection. Wrong symbol identities remain hard failures; unknown
or accepted submissions are never blindly retried. Existing bar/session/risk,
durability and quote-fence checks remain mandatory. No historical errors are
automatically replayed without a new valid admission.

Only final dual distance-rotation price rechecks allow an additional absolute
0.001 gap (0.1 percentage point, e.g. 2.10% -> 2.20%). Initial admission,
Signal limits, quantities, vacancy/follow rules and legacy sends are unchanged.
Each check starts from the original ceiling; tolerance cannot compound. The
panel reports the original ceiling and tolerance, with no per-frame logging.

Repeated uncompetitive rotation quotes skip incumbent identity/retention scans
only if even the highest available incumbent gap cannot beat the smallest
policy margin. This is a necessary-condition bound using fresh inputs, never a
cached decision; ordinary vacancies and exact rotation safety are preserved.
Presentation scans yield every 32 symbols and connection summaries every eight
connections, outside feed locks and before coherent order/position capture.
Per-feed health is reused from the display-only snapshot. Maintenance phases
separate feedback_prices / feedback_market_metrics / feedback_activity_timing.
No new production threads, frame drops or durability shortcuts. The pre-start
KITE 56-second sample is deliberately unchanged.

Inherited v49 capacity CPU work:
Capacity CPU work only; no trading rules, extra credits or quote eligibility changed.
With no registered/pending/unknown entry, do not rebuild the entry gate for cap
cancellation on every quote; exact callbacks and dispatch still publish gates,
and existing owned-position exits remain active. A cached exact BASE identity
can return before extra-credit scans; an owned NEW still checks its BASE route.
If ordinary filled slots are full and the separate BASE escape route is not
available, retain first capacity evidence/waiters without reading admission quotes,
ranking rotation victims or preparing quantities. Expired/completed plans do not
become capacity waiters. The mailbox pauses without dropping proofs when full
ordinary capacity plus physical/extra limits or a lack of ordinary vacancies
preclude all entries; exact ownership/publication changes wake it immediately.
No new threads, per-feed discard, stale-price result cache or polling queue added.

Inherited v48 NEW completed-Signal reconciliation:
At a later bar, reconcile owned NEW legs against a fresh, ready Signal whose
portfolio confirms the immediately preceding completed bar. Match symbol, NEW
leg and original entry bar exactly; another leg/bar is not a match. If absent,
use the existing exact MARKET exit flow (`new_signal_absent`) for real owned
quantity, cancelling any partial entry remainder first and accounting racing fills.
Do not close within the unconfirmed entry bar, from stale/not-ready/invalid input,
missing targets or inconsistent target/portfolio identities. Signal restart alone
is not evidence; a new internally consistent, completed authoritative book is.
Unknown closes and unpriced/partial fills retain ownership and their capacity
until exact reconciliation. A confirmed full absence exit releases its slot
without an additional intrabar stop/TP lock. Existing risk exits keep their locks.
Persist the triggering Signal bar/session/revision with position and close history.
This reuses the bounded position exit loop and caches normalization per publication;
no new thread, per-quote full-universe scan or dependency on a new market quote.
BASE/extra BASE/legacy exits and Signal-model rules are unchanged.

Inherited v47 ordinary BASE exception:
Trade-only exception: a valid Signal with fewer than four unexpired target legs
allows two additional ordinary BASE credits when normal position/funding capacity
blocks admission. Do not wait for a Signal fill or use the confirmed-follow path.
NEW cannot use these credits. Pending/in-flight/unknown/cancelling/filled identities
share two credits, including partials once; release only on exact terminal evidence
and preserve original same-bar exit locks. Extra orders remain in the ordinary
eight-group book and only fill a real vacancy, without borrowing rotation credits.
Funding uses the original second BASE tier: 30% of current Trade equity while the
youngest ordinary leg is under four bars old, otherwise 50%; same-symbol NEW's
paired BASE remains 50%. Minimum5U/exchange filters still apply.
Extra filled notional is exempt from the ordinary three-times-equity cap and does
not consume the four ordinary filled-leg slots. All real exposure, fees, PnL and
equity remain counted and shown. Normal legs retain their four-leg/3x rules.
Signal becoming full revokes new extra sends and schedules unfilled cancellations
under existing resting/deadline rules; filled BASE keeps its original next-bar exit.
No Signal-model capacity or exchange leverage settings are changed.

Inherited v46 cancellation rule:
Ordinary original-bar expiry now uses exact same-symbol REST `DELETE /fapi/v1/batchOrders`,
at most ten CIDs per request and one expiry batch in flight. Different symbols send
serially without the ordinary 1.5-second quiet period. No cancel-all endpoint is used.
Queued ordinary cancellations are promoted on expiry; running requests are not duplicated.
The first expiry bypasses any pre-bar ordinary retry timer; expiry failures retain exact
ownership and the existing bounded retry timer. Replies are matched per CID, not by position;
errors, missing members, unknown outcomes and unpriced fills do not release their identities.
Confirmed, unexpired follows are not swept into ordinary expiry batches. Normal non-expiry
rotation/withdrawal cancellations retain 15-second resting age and response-based 1.5-second
spacing; existing safety/leg-deadline exceptions remain. Existing workers are reused.

Inherited execution rule (dual v45): ordinary admission uses 1.85% for NEW/paired groups and 2.45% for BASE-only. Distance rotation starts at four effective ordinary groups and keeps the existing 0.30/0.22/0.20 percentage point improvement rules and 2.1% relative-distance ceiling. An unacknowledged, unknown, cancel-pending or unpriced ordinary group excludes only itself from victim selection, without freezing other eligible groups; its exact CIDs and capacity remain owned. A resumed rotation must mark its exact old group retiring before WS/mailbox admission registers replacement CIDs. Actual registration always checks the eight-group capacity; only the pre-retirement executable preflight can ignore it. Batch-send replacements without waiting for previous cancel acknowledgements, bounded by eight active ordinary groups plus eight retiring groups (at most 16 physical ordinary groups/32 CIDs; follow orders remain separate). Full retirement credits block new rotations, not real vacancy admission; UNKNOWN CIDs retain credits until exact terminal evidence. Preserve 15-second minimum resting age and the response-based 1.5-second serial cancel interval outside the v46 expiry exception above. Ordinary admission, proof validity, retries and final single/batch send checks end strictly at the original bar boundary, matching ordinary expiry cancellation; no post-bar grace remains in the dual ordinary path. Only confirmed, unexpired Signal targets may use the independent follow path; an expired BASE still listed in the completed-bar model is not an executable follow. At a new bar, expired ordinary groups owning capacity take priority over draining retired groups. A zero-fill rotation victim confirmed CANCELED/CANCELLED within its original bar can earn a new admission from post-cancel quotes, but never reuses old quote evidence or its former rotation permission. Exact plan/session, risk and ownership checks remain mandatory. Legacy v32 reservations below four groups cannot authorize a new replacement.

Historical dual v32 allowed rotation at any ordinary group count; dual v33 introduced the four-group floor. The current dual v34 rule above also raises the similar-price minimum improvement from 0.10 to 0.20 percentage points.
来源：`deliverables/v20106_independent_long_short_20261028/e802_config_c_mysql_20261112/dual_final_code_only_20261130`。
退出和资金以 `lib/config_c_exit_dual_final.py` 的实际函数为准；该文件部分旧注释仍写三仓，实际 `dual_empty` 分支为四腿。
源码摘要保存在 `config/dual_source.json`。这是指定策略的工程迁移，没有重新优化参数。

## 策略规则

| 项目 | NEW | BASE |
| --- | --- | --- |
| 成交额过滤 | 前20个3m格子的 quote volume 均值 ≤ 历史 NEW touch pool 的 q08 | 同指标 ≤ 历史 BASE touch pool 的 q20 |
| 买入偏移 | 基准价下方2.5% | 基准价下方3% |
| 退出 | 入场bar不止盈；后续4%止盈、6%跟踪，最长6根3m；后续有效完成bar Signal未持有同币同腿同入场bar则退出 | 入场后的下一根3m开始退出 |
| 硬止损 | 相对实际入场价25%，入场bar立即有效 | 同左 |

双方都要求过去20格 `(open-low)/open` 均值 ≤1.5%。缺少单币格子按0处理；缺少整个市场的格子会拦截新开仓，并每5秒以内重读一次有界历史进行修复。
特征只使用目标bar以前的数据。历史分位数使用之前完整月份的触价样本，至少3个月；这不是每根bar横截面的q08/q20。

同币可保留同一入场bar的一条NEW和一条BASE，不能跨bar给已有同币腿补仓。总计最多4腿，实际持仓敞口以已知权益的3倍为入场上限。
2026-11-30用户明确将敞口上限从参考策略的1.6倍提高为3倍，Signal模型与Trade发送许可同步采用3倍；50%/30%/20%请求金额及4腿实际持仓规则继续执行。用户随后明确“挂单不计算敞口”：普通挂单、配对BASE、补挂单、待撤和未知订单的未成交数量都不预占敞口；部分成交仅已成交的实际持仓数量计入。登记和发送时单独检查“当前实际持仓＋本单成交后的增量”是否超过3倍，不累计其他未成交订单。旧账本和已记账收益保留，更新后向前生效，不重算历史。
NEW在没有同币腿时请求50%权益；同bar NEW对应的BASE也请求50%。其他BASE按已有腿数和剩余腿的最小持有年龄使用50%/30%/20%规则，超过完整请求额度就放弃，不缩量塞入。
实盘容量按用户指令拆开：实际持仓最多4条独立腿，普通挂单最多8笔，补挂单另外最多3张。未成交挂单不占4个持仓名额。同币、同入场bar的NEW+配对BASE普通挂单合计1笔，单独NEW或BASE算1笔；配对两张仍有独立CID。补挂逐张计数，不进入普通8笔的计数。挂单/待撤/未知结果默认直到精确终态才释放对应挂单名额；2026-12-02用户明确的换单旧组例外：整组转独立待撤后释放普通名额，新组直接发送，全部物理身份继续核对。部分成交计1条实际持仓，未成交余量不计敞口；普通挂单未退组时保留其名额。BASE的50%/30%/20%资金档位按实际持仓计算，未成交挂单不推进该档位。
实际持仓加当bar退出锁达到4，或实际持仓敞口达到3倍权益时，撤销剩余入场挂单并撤回尚未发送任务的许可。交易所并发成交可能抢在撤单前到达；全部按精确CID如实记账并继续原退出规则，不丢弃成交或擅自强平来伪装容量限制。
最低5U、币对最低金额/数量及步长向上补量后，单笔若成交后的实际持仓仍必须满足3倍敞口；不放大平仓量。
止损和盘中止盈/跟踪退出释放的槽位锁到下一根bar；同bar不能反复复用这些槽位，新开仓已开始退出的同币腿也不能配对补挂。

跟踪线使用已完成bar的high，忽略入场bar的high，从年龄1开始更新，下一根bar生效。实盘根据当时可用报价触发MARKET，时间退出无需行情触发；盈亏只按自己确切的成交回报核算。
Signal模型按参考回测的OHLC规则记账，用于模型展示，不当作实盘成交凭证。

## 发送和状态恢复

按用户后续明确指令，同币同入场bar同时存在NEW+BASE候选时，两腿共用一次准入：任一腿通过即整组通过，配对BASE请求50%权益；先一次登记并持久化两个独立CID及确定的数量/价格，再batch发送两张。发送前报价复核亦共用准入，任一腿报价通过则两张一起发送；不再把剩余一腿降级到单单通道。有效数量/价格、精确身份、账户和时间条件必须满足，无法组成两张有效请求时整组不发送，并保留原因。已接单或结果未知的原CID不盲目重发来重新凑对。只有BASE候选时仍按原规则单挂BASE。数量/身份的持久化登记不代表挂单金额占用敞口。
配对两腿的登记和发送许可共用“任一腿通过”的结果，不分别以另一腿的单笔敞口条件拆开整组；实际持仓3倍上限及4仓限制仍用于阻止后续新风险。补挂仍只跟随未到期的实际Signal目标腿，不给已经到期的BASE重新开仓。
batch不是原子成交：每一档独立处理接受、拒绝、部分成交和未知结果；未知结果核对原CID，不重发整组。
撤单/入场/平仓回包若有正成交量但缺少可用均价，不把它当零成交或直接释放身份。先使用有效`avgPrice`、精确`cumQuote/数量`，或同一已记账数量的精确成本；否则保存`FILL_PRICE_PENDING`，继续核对原CID的账户流及精确查询。较小/迟到的成交量不能覆盖已报告的较大成交量，同数量较早非终态不能撤销已确认终态。待补齐均价期间暂停新入场，保留已有仓位/订单及正常退出管理；不以限价、现价或其他币/腿的成交价补账。工作线程只读取owner发布的门禁，不遍历账本。只有这类待补齐成交证据使用现有2秒快速查询参数；普通稳定订单仍维持300秒查询后备策略。真实已报告成交量可计入成交统计，收益只在成本证据齐全后入账。
发送前重查订单身份、当前bar、信号、账户、容量及预留数量/价格。精度更新改变实际数量时撤回未发送请求，重新评估。

默认保留现有的上一根完成close作为入场基准，CLI可切换 `--entry-reference bar_open`。历史touch pool始终来自参考代码的bar open。
NEW的准入距离仍为1.85%，同批BASE使用相同NEW基准的选单范围并检查自己的固定限价；只有BASE时按BASE自己的2.45%首次准入。
2026-12-02至2026-12-05之前的v15历史规则：先补满8组再比较换组，未满组只按1.85%新增。该限制已由2026-12-05用户最新指令撤销；历史验证记录保留，但不代表当前行为。

Historical v13/v14 rotation details: similar-price replacement formerly allowed a 0.10 percentage point improvement; the current dual v34 rule requires 0.20 percentage points. The 0.30/0.22 percentage point general margins and 2.1% relative-distance ceiling remain as stated in the current rule above.

2026-12-01恢复普通单/补挂自本机首次确认交易所接单起15秒最短保留；计划撤回、Signal无效/未就绪等普通撤单先撤回新发送许可，待满15秒再实际发送撤单。用户明确选择原bar到期、腿退出到期及仓位/敞口风控立即撤，平仓或外部平仓核对前撤掉未成交余量也不等待，15秒不延长原bar/腿期限。owner计时，不sleep或占用网络worker；确认时间与待撤期限持久化，重启不重新计满15秒，旧单缺确认时间则从首次确认或安排撤单起保守计时。补挂跟随Signal仍持有的原入场腿：按币、NEW/BASE、入场bar和position_id匹配，沿用原入场限价，到原退出时刻立即撤单，Signal撤回按上述15秒规则处理。匹配的未成交普通单可直接转为补挂，保留CID、价格和数量；缺失委托可在独立3张名额、4仓和3倍敞口允许时登记新CID。数量只在登记时确定，挂出后不随仓数变化撤改；已实际成交或已实际平仓的同一笔不再补挂。BASE确认时通常已经到下一根open的退出时间，不补挂已经到期的BASE。普通首次准入1.85%规则保持；补挂按原有规则要求有效报价，不套普通准入距离门槛。
2026-12-01普通撤单独立队列历史规则：普通撤单按价差排序逐张发送，返回后间隔1.5秒；一般撤单遵守首次接单后15秒最短保留。bar到期及风控撤单走原立即通道。当前距离换组亦复用该撤单队列。

参考回测以随机种子排列触价候选，实盘保留WS事件到达顺序竞争名额。因此价格基准、预留名额、候选顺序及真实成交都会造成与参考回测不同的结果；本次不承诺收益或逐tick复现。

旧版实际持仓、挂单尚未结束时，先用旧规则管理原身份和到期时间，结束后激活双腿账本。
只有旧清理记录时立即进入双腿模式；旧记录不触发自动查询、撤单或状态释放，也不阻挡新策略，由操作人手动处理。面板保留其CID/orderId供查看。
旧Signal账本保留原始字节备份 `.pre_dual_final.bak`；其旧持仓按原到期时间退出后再开新策略仓位。新执行账本不能直接交给 `--strategy legacy`。
手动/强制平仓须同时具备账户平仓证据与足量真实成交，先核对迟到的自身平仓成交。当前实际持仓的未知平仓单按原CID核对；已退出持仓留下的旧平仓记录保留给操作人，不再自动清理。

Signal和Trade均复用原完整面板：收益和持仓差异、最近候选、上一次完成持仓、漏开明细、WS报错、交易请求、发单及保存耗时继续显示。
同币NEW/BASE按腿和入场bar独立匹配，面板分别展示4仓、普通8笔（同时标明实际委托张数）、独立3张补挂和3倍敞口；Signal候选发布数不会标作实际发单数。

Signal的`candidate_templates`保留完整特征候选池；`desired`按有效本地tick镜像筛选，首次准入要求NEW锚点距离≤1.85%，配对BASE共用此范围，BASE单腿按自己的距离。允许负距离，同bar已准入计划有有效报价时保留；报价缺失/过期、候选失效、bar到期或Signal同币已有模型持仓时撤回。Signal不根据自己的剩余仓位数裁剪独立Trade候选池。镜像评估每次维护执行，不受3秒面板刷新限制。

Trade仍从完整候选池及自身实时tick/bid0独立准入，不等待Signal的镜像`desired`。Signal的“应挂单”与Trade实际挂单分别显示。
Trade当前挂单下方增加“双挂单逐腿判断”：优先显示已有挂单/持仓，再按最新报价与锚点限价的距离显示，最多8币对；每币分别展示NEW偏移2.5%、BASE偏移3%、限价、当前状态与未通过原因。QV失败显示实际QV20及该腿历史阈值；也显示波动、基准价、warmup、报价距离、当前账户/精度、4仓、普通8笔、独立3张补挂及3倍敞口等原因。全池过滤原因按腿汇总，多条件失败可重复计数。旧Signal未提供过滤证据时明确显示原因待确认，不推断QV失败。
逐腿展示复用下单的只读资金/数量检查，每3秒执行，不发送、查询或撤销订单；旧清理记录仍完全由操作人处理。

登记前预留失败会按Signal会话、币、入场bar和腿记录精确原因，并捕获该原因首次出现时的本地数值快照：权益、敞口及上限、占用槽位、持仓/挂单/待撤/部分成交的腿身份与原入场bar、退出槽位锁，以及数量准备已进行时的计划金额/准备数量/价格/所需敞口。未进入数量准备的检查明确标注未准备，不虚构下单金额。同币跨bar、同腿重复、同币两腿已占用、资金档位为零分别记录。
同一计划的每种原因只捕获一次；首次快照时间明确显示。进程内最多保留8192个计划键，淘汰时清除对应快照。反馈`order_attempts`含`last_skip_detail`和`reservation_rejections`。2026-12-01起，INFO级`trade.log`改为`dual reservation rejected summary=`：同会话、bar、原因合并，首次立即输出，其后每30秒有新增才输出，换会话/bar结算未输出尾数。计数是首次被拦截的计划腿数，不是请求次数；最多展示6个币/腿样例及槽位、普通组/委托张数、补挂、实际敞口。完整`occupied_legs`不再逐候选刷INFO；完整首次快照仍在进程内诊断中，DEBUG级可输出原`dual reservation rejected snapshot=`，原有历史日志文件不删除。默认INFO日志只保留聚合记录，不提供每个计划的完整历史快照归档。正常已占用同一计划的再次评估不伪装成登记前失败。已发单订单若另有历史拦截记录，面板明确以订单终态为准。
这些是本地容量/金额预检，不代表交易所冻结资金；新增证据不创建订单身份、不增加交易所查询或账本同步写入，不调整准入距离、仓位、退出或旧记录处理规则。生效后只记录新发生的检查，不能追补旧版本漏记的历史数值。

## 本地warmup与远端需求

远端仍只读现有96根已完成3m，以及一个约9KB的分位数JSON。没有新增长历史MySQL扫描，不增加K线保留时间；numpy仅用于本地导出。
当前交付 `config/dual_warmup.json` 支持 **202611、202612**。12月训练月份为202506至202611共18个月：NEW q08=13365.25319824，BASE q20=61878.6080436。11月原配置完整保留：NEW q08=13524.1141581，BASE q20=61087.9677693。

Windows本地导出示例，在 `ws_direct_v2` 内运行（原参考目录只有部分11月池；这里使用已重建完整11月池的本地目录）：

```powershell
$localBuild = 'var/validation_v2/warmup_202612'
& D:\program\python.exe -B -m scripts.build_dual_warmup --pool-dir "$localBuild/pool_cache" --pool-registration "$localBuild/registration.json" --start-month 202506 --through-month 202611 --out "$localBuild/december_only.json"
```

每个UTC月结束后，先用参考的数据流程重新生成完整的刚结束月份touch pool及其登记JSON，再将 `--through-month` 改为该月份，导出供下个月使用的JSON并同步到服务器。
2026-12-01已从本机MySQL重新读取完整11月及两天特征预热，确认最后真实bar为11月30日23:57 UTC、收盘边界12月1日00:00 UTC，全市场时间格无整根缺失；生成新的11月BASE/NEW池后与原17个月池合并计算12月阈值。原参考目录的部分11月池未覆盖。来源和验证见 `VALIDATION_DUAL_WARMUP_202612.md`。
导出脚本每次只输出一个目标月份；须把该月份合并到现有JSON的 `months`，保留历史月份，再验证 `DualWarmup.for_bar`。上面的命令只写临时文件，避免直接覆盖现有配置。
导出检查 `end_exclusive_utc`、月份截止、数组和哈希，并拒绝数据覆盖不足或尚未结束的月份。登记文件必须来自对应的新样本构建，不能只改日期。
缺少当月warmup时暂停新开仓，保留持仓与退出管理；不会自动沿用上月阈值。远端不自动生成月度池。

远端启动参数（执行前仍须完成原有账户、行情及部署流程）：

```bash
/opt/v9711-live/cloud/.venv/bin/python -B -u -m v9711_live.run_signal --strategy dual_final --warmup-file config/dual_warmup.json --entry-reference previous_close
/opt/v9711-live/cloud/.venv/bin/python -B -u -m v9711_live.execution.runner --strategy dual_final --enable-live --no-dry-run
```

以上参数已写入本地systemd模板，尚未在服务器启用。`--check-inputs` 只读路径，不连MySQL也不启动交易。
如选 `bar_open`，用本版本3m采集器的 `--open-snapshot-file ../var/klines_3m_open.json` 发布当前bar的open，并使其数据库/status参数与原采集器相同；替换原进程，不能同时运行两份写入者。
该镜像只保存当前bar，后台最多每200ms写一次，不向数据库写未完成K线。缺少某币当bar open时不为该币生成候选。
