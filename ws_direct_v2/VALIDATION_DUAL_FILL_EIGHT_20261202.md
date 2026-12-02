# v15：先补满8组普通挂单，再比较距离换组

用户明确要求：普通挂单先到8组再考虑换单。此调整仅作用于 `dual_final` 的 Trade 执行策略，不改变独立 Signal 模型、QV/warmup、限价、收益计算或退出规则。

## 最终行为

- 有效普通挂单不足8组时，保留已有委托。新候选满足原1.85%准入及既有身份、数量、时效和风控要求后，直接使用空位新增；双腿仍一起登记、持久化并batch发送。
- 未满8组时，不因新候选相对更近而撤旧，不使用2.1%的相对换组准入。例如旧组距离2.2935%、新候选1.9584%，即使改善0.3351个百分点，只要未满8组就保留旧组，新候选继续等普通准入。
- 第8组本身通过新增填入；之后的候选才进行距离换组。满8组沿用现有 `GapPolicy`，当前为至少0.22个百分点，符合旧组相近条件时为0.10个百分点；相对换组不超过2.1%。不改legacy模式共享策略。
- 满组换单仍直接发送新组，不等旧组撤单确认。原CID继续独立待撤、查询和成交核对，普通新增许可仍最多8组。
- NEW+配对BASE算一个有效普通组，独立3张补挂和换单旧组待撤不计入该8组；其他原因待撤/未知仍占其普通名额。
- 15秒最短保留、返回后1.5秒串行撤单间隔及到期/风控立即撤的例外保持。4条实际持仓腿、3倍实际持仓敞口及挂单不计算敞口的规则保持。
- 已在满8组时登记的换组许可可继续按原资格恢复/重试，即使旧组后来已经撤完；不因当前组数暂时下降而丢失该资格。旧版不足8组的未完成许可不再沿用，原委托身份和正常核对继续保留；不删除订单、不重发未知身份。

反馈新增 `dual_rotation.minimum_groups=8`、`fill_vacancies_first=true`，面板明确显示“先补满8组”。运行构建为 `20261202-dual-fill-eight-before-rotation-v15`。不需要因本次执行层修改重启Signal；生产拉取和Trade重启由操作人执行，本机未部署、重启或下单。

## 验证

在本地隔离测试夹具中执行，未访问真实交易接口：

```powershell
& D:\program\python.exe -B -m unittest tests.test_dual_rotation -q
& D:\program\python.exe -B -m unittest discover -s tests -q
```

- 针对性换组测试：47项通过，6.238秒。
- 全量测试：925项通过，49.088秒。完整输出位于忽略目录 `var/validation_v2/dual_fill_eight_full_tests_20261202.txt`。
- 覆盖1/5/7组填空位、首次1.85%含边界、未满组不借用换单准入、缺旧组报价仍可独立新增、满组改善门槛、真实异步worker被撤单阻塞时新batch仍发送、补挂不计普通组、精确身份与成交竞态、报价拒绝重试、重启和旧版许可失效、面板/反馈以及原撤单节奏。

## MAGMA / BLUAI 历史WS推送时间核查

用户同时要求核查触价前的tick/depth推送时间。代码和官方报文字段核对后的证据边界如下：

- 当前 `tick` 订阅为 `@aggTrade`，面板 `depth/bid0` 对应逐币 `@bookTicker`，不是全档订单簿depth。
- `collectors/ticker_ws.py` 使用 `data.get('T', data.get('E', 0))` 作为传给市场对象的时间，正常存在T时不保留E。因此旧面板的“交易所时间”通常是**成交/撮合时间T**，不能称为WS实际推送时间。
- 官方报文同时定义事件时间 `E` 和成交/撮合时间 `T`；本机接收时间是另一端独立时钟。即使保存E，它也应描述为事件时间，而不能视为精确的网络socket发送时间。
- 市场对象内存里的 `latest_ingress`、`processed` 和 `committed` 按币覆盖；`write_mirror` 原子覆盖最新快照，不追加逐帧历史，且快照只保留tick价格和对应交易所时间。
- 订单诊断保留本次触发和依据报价的T/本机接收时间，不等于整根bar所有tick/bookTicker的历史；账户流 `events.sqlite3` 保存账户/委托事件，也不是行情逐帧归档。
- 已查询的公开 `/fapi/v1/aggTrades` 返回历史成交时间T，没有原WS报文E或这台服务器的接收时间；不能借REST历史成交重建未保存的推送/接收序列。

用户现有诊断中可确认的选用行情时间（2026-12-02，UTC）：

| 币对 | 行情来源 | 报文T（日志交易所时间） | 本机接收 | 报文E |
| --- | --- | --- | --- | --- |
| MAGMAUSDT | 本次触发和依据bookTicker | 07:58:44.558 | 07:58:44.577 | 未保留 |
| BLUAIUSDT | 触发aggTrade | 11:14:02.033 | 11:14:02.038 | 未保留 |
| BLUAIUSDT | 依据bookTicker | 11:14:02.035 | 11:14:02.039 | 未保留 |

所以现有证据可以确认该次委托发送前已发生公开触价成交，**不能确认触价前全部bookTicker是否已有合格报价，也不能完整区分交易所事件生成、推送、网络和本机收取各阶段**。MAGMA的更早tick推送/接收时间同样不能从当前这份诊断补造。

官方说明aggTrade按100ms聚合推送、逐币bookTicker为实时更新。这不能证明某一笔一定晚100ms，也不能把T到本机的差值全部归因于网络。

官方来源：

- <https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/market>
- <https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public>
- <https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/market-data>

本次未添加全量行情写盘。若后续需要审计完整链路，应在事发前保存有界窗口的E、T、本机接收时间、价格及数据源，并限制容量和保留期；不能把缺失历史推断为已经记录的事实。
