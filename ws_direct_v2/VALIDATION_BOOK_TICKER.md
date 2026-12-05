# tick / bid0 OR 挂单验证（2026-11-20）

## 实现

- 相同币池、相同分组的独立 aggTrade/bookTicker WS 接入，同一 owner 队列。
- best bid `b` 和量 `B`，按 `u` 排除重复/倒退；分来源时间、连接和重连代次校验。
- 有效两路最小价格用于普通准入、候选排名、替换和 >2.1% 距离撤单。
- WS 单笔及 REST batch 发送前重新检查当次准入门槛；替换仍保留原优势要求。
- 临时报价不合格且请求未发出时允许后续重新评估，UNKNOWN 实际发送继续精确占位。
- tick-only 估值/镜像、signal/warmup、独立固定数量补挂、容量与 1.5 秒撤单间隔保留。

## 检查

从 `ws_direct_v2` 执行：

```powershell
& D:\program\python.exe -B -m unittest discover -s tests -v
```

结果：**324 项测试通过**。日志（忽略文件）：`var/validation_v2/book_ticker_tests.log`。

新增 19 项包括：

- 两路最小值、tick-only 估值及镜像、只有 book 就绪即可运行、单路断线与两路失效。
- 零买量、重复 updateId、重连前排队消息、报价过期及 book 事件不污染价格镜像。
- 只有 tick 合格、只有 bid 合格、两路都不合格、两路同时事件仍只登记/发送一笔。
- 两路均超 2.1% 才撤、行情都缺失时保留订单、补挂不因 bid 远离或仓数变化撤改。
- 满 8 单新旧都按双路口径比较、撤后补入和发送前仍满足 0.22pp 优势。
- 实际 WS 单笔/REST batch adapter 的发送前检查、报价暂时失格后允许重新准入。
- 24 组确定性随机双路行情及 book 断线场景中，增量 shortlist 与全量选择完全一致。
- 实际 consumer 的订阅 URL 和 bookTicker 解析，以及独立双路连接的分组/币池一致。

全部验证使用临时账本、模拟网络和离线报文，不依赖生产账户/真实订单。
现有 305 项回归继续覆盖订单身份、重试上限、重启、资金档位、部分成交和原撤单排队节奏。
其中丢 ACK 重启测试固定到 bar 内第 30 秒，避免实际测试运行时间临近 bar 结束时，模拟 +8 秒跨 bar 导致偶发失败；生产过期与对账逻辑未因此调整。
本地模拟验证不代替服务器网络连通性或实盘成交验证。

## trade 分路分组订阅历史基线（2026-11-20；bookTicker 于 2026-12-03 更新）

- 当时 trade 的 aggTrade 每组最多 100 币；bookTicker 每组最多 50 币。两路均在连接后各发送一条含完整币组的
  `SUBSCRIBE`，使用数值请求 ID。
- `result: null` 的匹配确认只记录日志，不标记行情就绪、不刷新行情时间。
  错误响应触发现有失效/重连流程；仍支持原始事件及 `data` 包装格式。
- aggTrade 保留默认 DNS、直连、自动 pong、30s ping、TLS 验证及现有重试/时效要求。
  独立 ticker collector 默认继续 URL 订阅，诊断工具仍保留历史 200 币分组边界。
- 当时 647 币的双路 receiver 调度验证：aggTrade 7 组（100×6+47），bookTicker 13 组（50×12+47），全币池无遗漏。
- 本次命令：`& D:\program\python.exe -B -m unittest tests.test_book_ticker_v2 tests.test_ws_direct tests.test_ws_pressure_v2 tests.test_ticker_readiness tests.test_ws_connection_probe -q`。
  **109 项通过**，含真实本地回环 WS 的两种流/两种报文格式，以及仅 ACK 无行情、
  重连重订阅、订阅拒绝等验证；未发送真实订单，未修改生产账本。
- 服务器是否仍会异常断线需更新后观察；本地测试不证明此前故障根因已消除。

订阅协议依据：[Binance USDⓈ-M Live Subscribing/Unsubscribing](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/Live-Subscribing-Unsubscribing-to-streams)。

## bookTicker 端点复测（2026-12-03）

此前 `/ws` 单币连接数秒内异常关闭，而 `/stream?streams=<100 symbols>` 曾跑满 30 秒，
据此曾将 bookTicker 调整到组合流 URL。后续复测表明单条批量订阅的具体入口很关键：
`/public/ws` 批量订阅 50 币已收到 ACK 并持续输出行情，所贴日志至少覆盖 40 秒；早期数秒内
事件时间延迟偏高，约 30 秒后降至个位数毫秒区间。该证据推翻“URL 组合流是唯一可用路线”的判断。

2026-12-03 的基线曾使用每组最多 50 币的 `/public/ws` 批量 `SUBSCRIBE`。
647 币时该基线 bookTicker 分为 13 组，启动仍逐组完成握手和订阅后再间隔启动下一组；分组独立接收与重连，
报价新鲜度、队列和准入规则不变。此次粘贴的测试尚未提供 600 秒最终汇总，因此只证明日志所覆盖窗口内
收到了行情，不能据此确认完整 10 分钟或长期稳定性。

## VPS bookTicker 重连退避修正（2026-12-03）

VPS `trade.log` 在约 47 秒片段内记录到 23 次断线，涉及 10 个组；group 5 出现 6 次。
21 次为 `no close frame received or sent`，另有 2 次 keepalive ping timeout。失败连接寿命约 4–52 秒，
故障后同组通过 `/public/ws` 成功重订阅并再次收到行情，说明端点和订阅已生效，故障发生在持续连接阶段。

代码曾把 `read_timeout=None` 当作已稳定；短连接只要收过一条行情，就在重试等待后将退避重置到 1 秒，
造成短时间反复重连。现统一以连接实际寿命判断：只有存活满 30 秒的连接断开后才重置到 1 秒；
更短的连接按 1/2/4/8/16/30 秒指数退避，并保留组间错峰。
35 项接收器、bookTicker 和探针回归通过；该修复只改善断线后的重连节奏，不会阻止交易所或网络继续断开。
VPS 日志没有底层 TCP/TLS RST 证据，当前无法确认远端主动断开、网络路径还是服务器压力是最初断线的根因。

## 启动串行连接、depth 优先（2026-11-20）

- 首次启动先依次连接全部 bookTicker 组，再依次连接 aggTrade 组。每组完成握手，
  并完成 URL 组合流连接或 SUBSCRIBE 发送后等待 1s，才发起下一组；已有组继续接收，状态线程不等待这些间隔。
- 首轮失败会记录原错误并释放启动等待，间隔 1s 后继续其他组，失败组按原策略独立重连。
  启动完成信号与行情就绪分离，订阅确认仍不授权使用行情；后续重连不走该首次启动队列。
- 停止时取消启动等待/间隔及所有已发起的 receiver，不在停止后继续启动新连接。
- 相关回归命令：`& D:\program\python.exe -B -m unittest tests.test_book_ticker_v2.BookReceiverTests tests.test_book_ticker_v2.SubscribeReceiverTests tests.test_ticker_readiness tests.test_ws_pressure_v2.ReceiverRecoveryTests tests.test_ws_direct -q`。
  **59 项通过**。包括 647 币双路 14 组顺序、13 次间隔、真实 1s 间隔、订阅发送未完成时
  保持等待、首轮握手失败继续、启动握手/间隔中停止，以及原有超时/重连/解析回归。
  测试使用临时状态及本地回环 WS，未发送真实订单或修改生产状态。

## 135 币 bookTicker 分组调整（2026-12-05）

Trade 本机 bookTicker 默认改为每条连接订阅最多 135 个币对，aggTrade 仍是每条连接最多 100 个。
647 币时 bookTicker 由 13 条连接降为 5 条（135×4+107），连接启动间隔和每组独立重连规则不变。
对应回归用例已更新以覆盖实际完整币池展开、5+7 条连接数和 11 次启动间隔，本轮未运行测试。
relay 模式下 depth relay 仍按独立配置保持 50 币分组，只有本机 bookTicker 改为 135 币分组。当前尚无 135 币单连接的 VPS 长时稳定性数据，应观察各组首帧时间、断连频率、收报源龄与缓冲增长。
