# dual_final 迁移说明

来源：`deliverables/v20106_independent_long_short_20261028/e802_config_c_mysql_20261112/dual_final_code_only_20261130`。
退出和资金以 `lib/config_c_exit_dual_final.py` 的实际函数为准；该文件部分旧注释仍写三仓，实际 `dual_empty` 分支为四腿。
源码摘要保存在 `config/dual_source.json`。这是指定策略的工程迁移，没有重新优化参数。

## 策略规则

| 项目 | NEW | BASE |
| --- | --- | --- |
| 成交额过滤 | 前20个3m格子的 quote volume 均值 ≤ 历史 NEW touch pool 的 q08 | 同指标 ≤ 历史 BASE touch pool 的 q20 |
| 买入偏移 | 基准价下方2.5% | 基准价下方3% |
| 退出 | 入场bar不止盈；后续4%止盈、6%跟踪，最长6根3m | 入场后的下一根3m开始退出 |
| 硬止损 | 相对实际入场价25%，入场bar立即有效 | 同左 |

双方都要求过去20格 `(open-low)/open` 均值 ≤1.5%。缺少单币格子按0处理；缺少整个市场的格子会拦截新开仓，并每5秒以内重读一次有界历史进行修复。
特征只使用目标bar以前的数据。历史分位数使用之前完整月份的触价样本，至少3个月；这不是每根bar横截面的q08/q20。

同币可保留同一入场bar的一条NEW和一条BASE，不能跨bar给已有同币腿补仓。总计最多4腿，入场总敞口不得超过已知权益的3倍。
2026-11-30用户明确将敞口上限从参考策略的1.6倍提高为3倍，Signal模型、Trade数量预留与发送许可同步采用3倍；50%/30%/20%请求金额及4槽规则继续执行，3倍是上限。旧账本和已记账收益保留，更新后向前生效，不重算历史。
NEW在没有同币腿时请求50%权益；同bar NEW对应的BASE也请求50%。其他BASE按已有腿数和剩余腿的最小持有年龄使用50%/30%/20%规则，超过完整请求额度就放弃，不缩量塞入。
实盘将未完成挂单和撤单中订单也占用这4个名额；部分成交订单和对应持仓只算一腿，但保留整张入场单的资金预留。
最低5U、币对最低金额/数量及步长向上补量后，仍必须满足3倍敞口；不放大平仓量。
止损和盘中止盈/跟踪退出释放的槽位锁到下一根bar；同bar不能反复复用这些槽位，新开仓已开始退出的同币腿也不能配对补挂。

跟踪线使用已完成bar的high，忽略入场bar的high，从年龄1开始更新，下一根bar生效。实盘根据当时可用报价触发MARKET，时间退出无需行情触发；盈亏只按自己确切的成交回报核算。
Signal模型按参考回测的OHLC规则记账，用于模型展示，不当作实盘成交凭证。

## 发送和状态恢复

同币两档均可准入时，先将两条独立CID及资金预留持久化，再一次batch发送。名额不足或其中一档发送前被拦截时，可只发剩余一档。
batch不是原子成交：每一档独立处理接受、拒绝、部分成交和未知结果；未知结果核对原CID，不重发整组。
发送前重查订单身份、当前bar、信号、账户、容量及预留数量/价格。精度更新改变实际数量时撤回未发送请求，重新评估。

默认保留现有的上一根完成close作为入场基准，CLI可切换 `--entry-reference bar_open`。历史touch pool始终来自参考代码的bar open。
NEW的准入距离仍为1.85%，同批BASE使用相同NEW基准的选单范围并检查自己的固定限价；只有BASE时按BASE自己的1.85%准入。
双腿模式只在原入场bar挂单，到期、计划撤回时撤单；不使用旧版8挂单轮换、15秒最短保留和跨bar signal-follow补挂。
参考回测以随机种子排列触价候选，实盘保留WS事件到达顺序竞争名额。因此价格基准、预留名额、候选顺序及真实成交都会造成与参考回测不同的结果；本次不承诺收益或逐tick复现。

旧版实际持仓、挂单尚未结束时，先用旧规则管理原身份和到期时间，结束后激活双腿账本。
只有旧清理记录时立即进入双腿模式；旧记录不触发自动查询、撤单或状态释放，也不阻挡新策略，由操作人手动处理。面板保留其CID/orderId供查看。
旧Signal账本保留原始字节备份 `.pre_dual_final.bak`；其旧持仓按原到期时间退出后再开新策略仓位。新执行账本不能直接交给 `--strategy legacy`。
手动/强制平仓须同时具备账户平仓证据与足量真实成交，先核对迟到的自身平仓成交。当前实际持仓的未知平仓单按原CID核对；已退出持仓留下的旧平仓记录保留给操作人，不再自动清理。

Signal和Trade均复用原完整面板：收益和持仓差异、最近候选、上一次完成持仓、漏开明细、WS报错、交易请求、发单及保存耗时继续显示。
同币NEW/BASE按腿和入场bar独立匹配，面板使用4槽/3倍规则；Signal候选发布数不会标作实际发单数。

Signal的`candidate_templates`保留完整特征候选池；`desired`按有效本地tick镜像筛选，首次准入要求NEW锚点距离≤1.85%，配对BASE共用此范围，BASE单腿按自己的距离。允许负距离，同bar已准入计划有有效报价时保留；报价缺失/过期、候选失效、bar到期或Signal同币已有模型持仓时撤回。Signal不根据自己的剩余仓位数裁剪独立Trade候选池。镜像评估每次维护执行，不受3秒面板刷新限制。

Trade仍从完整候选池及自身实时tick/bid0独立准入，不等待Signal的镜像`desired`。Signal的“应挂单”与Trade实际挂单分别显示。
Trade当前挂单下方增加“双挂单逐腿判断”：优先显示已有挂单/持仓，再按最新报价与锚点限价的距离显示，最多8币对；每币分别展示NEW偏移2.5%、BASE偏移3%、限价、当前状态与未通过原因。QV失败显示实际QV20及该腿历史阈值；也显示波动、基准价、warmup、报价距离、当前账户/精度、4槽及3倍敞口等原因。全池过滤原因按腿汇总，多条件失败可重复计数。旧Signal未提供过滤证据时明确显示原因待确认，不推断QV失败。
逐腿展示复用下单的只读资金/数量检查，每3秒执行，不发送、查询或撤销订单；旧清理记录仍完全由操作人处理。

登记前预留失败会按Signal会话、币、入场bar和腿记录精确原因，并捕获该原因首次出现时的本地数值快照：权益、敞口及上限、占用槽位、持仓/挂单/待撤/部分成交的腿身份与原入场bar、退出槽位锁，以及数量准备已进行时的计划金额/准备数量/价格/所需敞口。未进入数量准备的检查明确标注未准备，不虚构下单金额。同币跨bar、同腿重复、同币两腿已占用、资金档位为零分别记录。
同一计划的每种原因只捕获/输出一次；首次快照时间明确显示，之后同原因不按tick刷日志。进程内最多保留8192个计划键，淘汰时清除对应快照。反馈`order_attempts`含`last_skip_detail`和`reservation_rejections`；`trade.log`输出`dual reservation rejected snapshot=`，重启后仍可查文件中的既有记录。正常已占用同一计划的再次评估不伪装成登记前失败。已发单订单若另有历史拦截记录，面板明确以订单终态为准。
这些是本地容量/金额预检，不代表交易所冻结资金；新增证据不创建订单身份、不增加交易所查询或账本同步写入，不调整准入距离、仓位、退出或旧记录处理规则。生效后只记录新发生的检查，不能追补旧版本漏记的历史数值。

## 本地warmup与远端需求

远端仍只读现有96根已完成3m，以及一个约7KB的分位数JSON。没有新增长历史MySQL扫描，不增加K线保留时间；numpy仅用于本地导出。
当前交付 `config/dual_warmup.json` 支持 **202611**，训练月份为202506至202610共17个月：NEW q08=13524.1141581，BASE q20=61087.9677693。

Windows本地导出示例，在 `ws_direct_v2` 内运行：

```powershell
$referenceRoot = 'D:/0606/deliverables/v20106_independent_long_short_20261028/e802_config_c_mysql_20261112/dual_final_code_only_20261130'
& D:\program\python.exe -B -m scripts.build_dual_warmup --pool-dir "$referenceRoot/pool_cache" --pool-registration "$referenceRoot/results_engine_compare/registration.json" --start-month 202506 --through-month 202610 --out config/dual_warmup.json
```

每个UTC月结束后，先用参考的数据流程重新生成完整的刚结束月份touch pool及其登记JSON，再将 `--through-month` 改为该月份，导出供下个月使用的JSON并同步到服务器。
当前参考登记的数据只到2026-11-30 07:33 UTC，不足以支持202612 warmup；日历跨月也不能直接把这份部分11月缓存当作完整样本。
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
