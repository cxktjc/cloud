# 2026-12-03 行情WS诊断、分组及接收任务修复

本次在 `9efe405` 上修改。本地代码和测试已完成；没有部署、重启服务、查询交易账户或发送订单。

## 结论与证据边界

已确认并修复：

1. `DualMarket.update_book()` 使用了aggTrade的100币分组映射，而bookTicker按50币分组。
   例如第3个book组属于第2个agg组，重连后的去重键可能继续使用错误代次，误拒重复起点的updateId。
   现在只读取 `self.book.group_for` 和该组generation；保留价格、数量及updateId原有检查。
   这解释一类重连后有效报价被拒的问题，不能据此断言它造成了远端TCP关闭。
2. `DirectMarket._receive()` 给四元组接口传了三元组，单源模式会在启动时报错。
   现在DirectMarket和DualMarket都使用明确的 `(feed, stream, endpoint, subscribe)`。
3. aggTrade失败后可能回退到不适用的public行情端点。现在bookTicker和aggTrade各自保持public/market路由。
   实盘批量订阅使用 `/public/ws` 与 `/market/ws`；URL模式保持 `/public/stream?streams=...` 与
   `/market/stream?streams=...`。自定义端点保留原值。

官方路由与订阅格式已核对：[Connect](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/Connect)、
[Live Subscribing](https://developers.binance.com/en/docs/products/derivatives-trading-usds-futures/websocket-market-streams/Live-Subscribing-Unsubscribing-to-streams)。
`/market/ws` 是本次明确选择的批量订阅入口；没有证据证明旧 `/market/stream` 本身不能接收SUBSCRIBE。

用户已有DummyState单组测试也能复现断线，说明策略和QuoteQueue不是该次断线的必要条件。
抓包中部分连接由远端方向先FIN，但尚不能把全部443连接与bookTicker对应。
是否与接入节点、链路或负载有关仍需服务器对照测试，不能宣称已根治EOF，也不能推断被交易所封禁或限频。

## 连接诊断

新增 `collectors/ws_diagnostics.py`，由正式consumer和独立探针复用连接诊断。
每次重连产生新的 `connection_id`，记录stream、group、generation、完整URL、订阅数、
peer/local四元组、TLS版本、建连耗时、原始及有效消息数、Ping RTT和近期事件循环延迟。

生命周期包含CONNECTING、HANDSHAKE_COMPLETE、SUBSCRIBE_SENT、SUBSCRIBE_ACK、
FIRST_RAW_MESSAGE、DATA_READY、DISCONNECTED、RECONNECTING；主动停止和定时重连另有阶段。
ACK不等于行情就绪。原始收包、有效报价、完成决策的时间分别是
`last_wire_received`、`last_valid_quote`、`last_decided_quote`，均为本机epoch秒。
最后一项表示owner完成处理该报价的本机时间。独立探针无owner，所以最后一项为null。

首个异常在websocket上下文清理前捕获，先撤销该行情组，再记录异常链、cause/context、
sent/rcvd close、底层transport/parser异常及请求压力。保留原有简短连接/断线日志，方便继续grep。
异常区分transport关闭、reset、keepalive、订阅、建连超时、本地处理、过载和任务取消。
正常停止不计异常断线；BufferError保持读取，按原有规则禁用旧报价。

不逐条打印行情，不开启websockets全量DEBUG，不在热路径查IP、排序或写独立文件。
生产仅更新计数及最新时间；探针的延迟样本固定容量，5秒才聚合一次。
`V9711_WS_TRACEBACK=first` 是默认值，同一receiver同类错误仅首次带堆栈，可选 `all` 或 `none`。
`V9711_WS_DIAGNOSTICS=0` 关闭额外生命周期INFO日志，异常与原有日志仍保留。

## 重连和监督

初次仍逐组启动bookTicker，再启动aggTrade；每组握手并发送订阅后间隔1秒。
单组启动等待上限35秒，异常或卡住不会无限阻塞后续全部组。
receiver意外返回或抛异常会先撤销对应组，再独立重启，不取消健康组。

行情接收线程内所有初连/重连共享最多2个并发握手，开始时间至少相隔0.25秒。
原有1/2/4/8/16/30秒退避及稳定30秒才重置保留，另加0～0.25秒随机抖动和原有组号错峰。
限制只影响建连，不限制已连接socket的读取。它不控制独立的账户流和交易下单连接。
启动日志打印实际分组及总连接数：647币时bookTicker13组、aggTrade7组，共20条；700币时14+7共21条。

没有改变QuoteQueue、A→B→A事件顺序、过期检查、队列上限、发送前复查、仓位/订单规则或心跳参数。
没有增加生产IP优选或固定IP；先用诊断数据确认是否存在可重复的节点差异。

## Ubuntu只读测试

以下命令从同一份 `config/symbols.txt` 顺序选组。raw是独立JSON接收，consumer是正式
`consume_group()`配DummyState；两者都不接策略、账户、生产写盘或订单模块。
先顺序运行同组、同参数的两种模式；工具在观察期内自动记录断线和重连，不因首次断线提前结束。

```bash
cd /opt/v9711-live/cloud/ws_direct_v2
/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.ws_stability_probe \
  --mode raw --stream bookTicker --group-size 50 --group-count 1 --seconds 600 \
  2>&1 | tee /tmp/book_raw_50.log

/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.ws_stability_probe \
  --mode consumer --stream bookTicker --group-size 50 --group-count 1 --seconds 600 \
  2>&1 | tee /tmp/book_consumer_50.log
```

只复现正式第5组时，两条命令均加 `--start-group 5`。随后逐级使用
`--group-size 1/25/50/100 --group-count 1`，以及50币的4、7、13组。
组数不可超过实际币池；647币只有13个50币组，700币才有14组。大量并行探针会额外增加机器连接和负载，
所以每轮只跑一个探针，并记录当时Trade是否运行。

其他官方入口对照（raw/consumer各跑一次，保持分组与时长一致）：

```bash
/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.ws_stability_probe \
  --mode raw --stream bookTicker --subscribe-mode url --group-size 50 --seconds 600

/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.ws_stability_probe \
  --mode raw --stream aggTrade --subscribe-mode subscribe --group-size 50 --seconds 600

/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.ws_stability_probe \
  --mode raw --stream aggTrade --subscribe-mode url --group-size 50 --seconds 600
```

默认自动选择对应入口，也可显式传 `--endpoint`。SUBSCRIBE模式使用 `/public/ws` 或 `/market/ws`；
URL模式使用 `/public/stream` 或 `/market/stream`，工具追加streams参数。
心跳默认30/20秒，与正式Trade一致；可显式指定 `--ping-interval` 和 `--ping-timeout`。

按当前DNS节点对照：

```bash
/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.ws_stability_probe --resolve-only

# 将IP替换为本次DNS解析结果；两种模式使用同一个IP。
/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.ws_stability_probe \
  --mode raw --peer-ip IP --group-size 50 --seconds 600
/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.ws_stability_probe \
  --mode consumer --peer-ip IP --group-size 50 --seconds 600
```

`--peer-ip` 仅改变连接目标，URL Host、TLS SNI、证书校验保留。不改hosts，不把测试IP写回生产。
日志START包含完整币组、DNS、库版本和参数。HANDSHAKE_COMPLETE包含local端口和peer；
STATS每5秒输出累计收包、速率、有效数、原始收包最大间隔、有效收包间隔、循环延迟、
RTT及事件E时间延迟P50/P95/P99/最大值。延迟依赖两端时钟，负值另计；RTT=0通常表示尚无测量。
延迟分位数是有界样本，不能当完整逐笔分布。FINAL的SUMMARY按组/IP输出连接次数、
寿命最短/平均/最长、异常分类、断线率与订阅ACK成功率；URL模式ACK成功率为null。
主动停止单列，不计异常断线；连接未成功时不能归属的尝试放在unconnected。

另开终端抓包后再运行探针：

```bash
sudo timeout 120 tcpdump -ni any -tttt -vv \
  'tcp port 443 and (tcp[tcpflags] & (tcp-fin|tcp-rst) != 0)'
```

用同一时间窗口、peer IP及local临时端口对应具体connection_id，区分远端先FIN与本机先关闭。
只看全部443的FIN数量不足以归因某条行情连接；超时结束返回124不表示抓包失败。

## 本地验证与性能

测试覆盖真实回环socket的ACK/数据/停止，两种probe模式、原始与有效时间隔离、
异常先于清理、首次堆栈去重、连接限速、卡住启动、receiver意外退出、分组代次和端点路由。
既有3项测试在基线也失败：2项把无效book事件的原始价格误写成0，1项把所有INFO日志都计作拒绝摘要。
本次只修正这些测试的断言；无效报价仍不得准入，拒绝摘要仍只按指定日志统计。

完整回归 `unittest discover -s tests`：962项通过，耗时56.278秒。
修改后的consumer、诊断、探针、market及新增测试/测速脚本通过py_compile；git diff --check通过。
离线比较使用同一解释器加载Git基线 `9efe405` 与当前代码，合成JSON帧进入真实内存行情/owner回调；
没有网络、TLS、策略计算、持久化或真实订单，不能据此承诺两核实盘CPU或漏单率。
Windows两侧都使用perf_counter_ns避免16ms粗时钟干扰；交替执行顺序，各跑三轮。

每轮28,000帧，以下是三轮中位数（耗时和CPU只含合成接收/owner测量段）：

| 负载 | 指标 | 基线9efe405 | 修改后 |
| --- | --- | ---: | ---: |
| 目标14,000条/秒 | 实际吞吐（条/秒） | 13,976 | 13,973 |
| 目标14,000条/秒 | CPU秒 | 0.7969 | 0.7500 |
| 目标14,000条/秒 | receive-to-decision P50/P99（微秒） | 17.1 / 57.8 | 17.4 / 60.7 |
| 目标14,000条/秒 | 事件循环最大延迟（毫秒） | 15.607 | 15.520 |
| 不限速 | 吞吐（条/秒） | 40,628 | 39,878 |
| 不限速 | CPU秒 | 0.6875 | 0.7031 |
| 不限速 | receive-to-decision P50/P99（微秒） | 16.8 / 40.0 | 17.0 / 37.3 |
| 不限速 | 事件循环最大延迟（毫秒） | 0.230 | 0.373 |

所有测量段队列过期及溢出为0。不限速吞吐中位数降低约1.85%；14,000条/秒档吞吐基本持平。
CPU和尾延迟存在运行波动，不能把个别数字下降认定为优化收益。
节流档约16ms最大循环延迟包含Windows计时器调度；不限速修改后三轮最大循环延迟范围0～1.318ms。
这些结果证明本地新增统计开销较小，不能替代Ubuntu两核、真实策略及网络负载测试。

```powershell
& D:\program\python.exe -B -m unittest discover -s tests
& D:\program\python.exe -B -m tests.benchmark_ws_diagnostics --rate 14000 --seconds 2 --repeats 3
& D:\program\python.exe -B -m tests.benchmark_ws_diagnostics --rate 14000 --seconds 2 --repeats 3 --unpaced
```

## 应用与回滚

没有增加必须修改的环境配置，日志配置按上述默认生效；原有生产启动命令不变。
代码提交后由用户选择更新和重启Trade；本次无需重建warmup或重启Signal。
回滚用 `git revert <本次提交ID>` 生成反向提交，再由用户按原流程更新Trade。
不要删除或重建执行账本，不用回滚代码替换历史订单状态。
