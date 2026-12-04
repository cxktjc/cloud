# depth5@100ms → 腾讯云内网/公网TCP → Trade v2

新增可选行情源；本次没有部署、启动生产Trade、改账本或执行真实订单。
采集服务器A主动向当前交易服务器B `10.7.0.16:18765/TCP` 推送。
B在本机内网IP监听；公网模式通过腾讯云公网IP映射接入同一监听，来源IP必须显式允许。

## 文件和处理链路

- `collectors/depth_relay.py`：A的采集/转发CLI。上游50币一组，一条批量订阅
  `<symbol>@depth5@100ms`，从五档中取最高有效bid及最低有效ask，附数量和原始时间。
- `collectors/depth_wire.py`：紧凑JSON行协议、挑战应答和逐帧HMAC-SHA256、数字/品种验证。
- `v9711_live/execution/depth_relay.py`：B的接收器，直接调用现有 `DualMarket.update_book()`。
- `ws_market.py`：relay模式同时保留转发depth5、本机直连bookTicker和本机aggTrade；三路独立管理连接代次。
- `scripts/probe_depth_relay.py`：B的只读测试接收端，使用真实解析/队列/owner路径，但没有账户或交易调用。

订阅使用官方public入口；采用前五档快照，不把增量depth变更项误认成买一，也不构建全量订单簿。
[官方Partial Book Depth接口](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public#partial-book-depth-streams)。

## 公网测试：行情机43.165.186.215 → 交易机43.128.252.22

两机先在仓库根目录执行 `git pull --ff-only`，使用完全相同的币池及共享密钥文件。
公网IP经NAT映射到本机内网地址；本交易机已经确认可监听 `10.7.0.16`，继续使用它作为bind。
公网目标 `43.128.252.22` 只填在采集端 `--target`，无需给网卡添加公网IP或修改系统路由。
[腾讯云公网服务说明](https://cloud.tencent.com.cn/document/product/213/5224)。

交易机安全组入站允许来源 `43.165.186.215/32` 的TCP18765；若行情机出站受限，允许目标
`43.128.252.22/32` 的TCP18765。允许规则应先于匹配的拒绝规则生效。
[腾讯云安全组说明](https://cloud.tencent.com/document/product/213/112610)。
当前传输是未加密TCP，逐帧HMAC验证完整性和来源密钥；不把MAC鉴权称为TLS加密。
若两边密钥文件尚未同步，先通过公网SSH复制A现有文件到B：
`scp /opt/v9711-live/depth-relay.key root@43.128.252.22:/opt/v9711-live/depth-relay.key`。

交易机B先启动只读接收端（不与relay模式Trade同时占用端口）：

```bash
cd /opt/v9711-live/cloud/ws_direct_v2
/opt/v9711-live/cloud/.venv/bin/python -B -u -m scripts.probe_depth_relay \
  --bind 10.7.0.16 --port 18765 --seconds 600 \
  --allow-peer 43.165.186.215 \
  --secret-file /opt/v9711-live/depth-relay.key
```

行情机A测试公网连通后，启动采集转发：

```bash
nc -vz -w 3 43.128.252.22 18765

cd /opt/v9711-live/cloud/ws_direct_v2
/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.depth_relay \
  --target 43.128.252.22 --port 18765 --group-size 50 --shards 2 \
  --secret-file /opt/v9711-live/depth-relay.key
```

成功时A出现两条 `relay connected`，B的 `active_shards` 是 `[0,1]`，`quotes`/`book_received`持续增加。
`nc`只验证TCP连通，短连接未发送HELLO会产生一条接收端拒绝日志，不代表正式鉴权失败。

探针结束后，B启动Trade前设置：

```bash
export V9711_BOOK_SOURCE=relay
export V9711_DEPTH_RELAY_BIND=10.7.0.16
export V9711_DEPTH_RELAY_PORT=18765
export V9711_DEPTH_RELAY_SHARDS=2
export V9711_DEPTH_RELAY_ALLOWED_PEERS=43.165.186.215
export V9711_DEPTH_RELAY_SECRET_FILE=/opt/v9711-live/depth-relay.key
```

随后执行原Trade启动命令；systemd需设置服务自己的环境配置。
`--allow-peer` 可重复，显式参数覆盖探针的同名环境配置；环境变量支持逗号分隔的精确IP列表。
配置非空名单后，只接受名单中的来源（包括内网/loopback来源也必须列出）；未配置时保留原私网来源策略。
匹配来源后仍需完成共享密钥、币组、分片及逐帧MAC/seq校验；拒绝未列出的来源发生在读取HELLO前，
不会改变任何行情代次或交易状态。名单检查只在建连时执行，逐条报价路径不增加IP判断。
时效限制沿用150ms；公网实际延迟及过期拒绝情况用上述两机探针观察。

## 内网模式准备

两机都更新同一份代码，并保持 `ws_direct_v2/config/symbols.txt` 完全一致。
双方握手验证实际币组SHA256、协议版本和分片数；不一致则拒绝接入，不猜测币组映射。
A默认50币一组、2条转发连接；B的Trade对应配置相同。
A只需要代码、symbols.txt、Python3.11+和websockets17.x，不需要交易API密钥、MySQL或执行账本。
若A使用不同虚拟环境路径，将下列命令的Python路径替换为它自己的解释器即可。
腾讯云VPC路由和安全组须允许A内网IP访问B的TCP18765，不需要开放公网。
两机保持NTP/chrony同步；报价时间顺序/超前偏差超过20ms会拒绝该连接。

A生成一次共享的行情链路密钥，再通过SSH复制同一个文件到B：

```bash
umask 077
openssl rand -hex 32 > /opt/v9711-live/depth-relay.key
scp /opt/v9711-live/depth-relay.key root@10.7.0.16:/opt/v9711-live/depth-relay.key
```

只生成一次，不在两机各生成不同内容。该文件不放仓库，不是交易API密钥。
所有命令均可用 `V9711_DEPTH_RELAY_SECRET_FILE` 指定同一文件；也支持环境变量
`V9711_DEPTH_RELAY_SECRET`，程序不打印密钥。内网数据未加密，但逐帧MAC验证完整性。
挑战绑定每条TCP连接；抓取旧连接的合法帧不能在新连接重放，正文被改动也会拒绝。

## 先跑只读验证（内网）

B先停止旧Trade，避免与只读探针争用端口；Signal无需停止。然后在B运行：

```bash
cd /opt/v9711-live/cloud
git pull --ff-only
cd ws_direct_v2
/opt/v9711-live/cloud/.venv/bin/python -B -u -m scripts.probe_depth_relay \
  --bind 10.7.0.16 --port 18765 --seconds 120 \
  --secret-file /opt/v9711-live/depth-relay.key
```

在A另一个终端运行（同一份代码/币池，Python需3.11+和websockets17.x）：

```bash
cd /opt/v9711-live/cloud/ws_direct_v2
/opt/v9711-live/cloud/.venv/bin/python -B -u -m collectors.depth_relay \
  --target 10.7.0.16 --port 18765 --group-size 50 --shards 2 \
  --secret-file /opt/v9711-live/depth-relay.key
```

A前组完成握手并发出订阅后，至少1秒再开后组；首组失败/超时也会继续后组。
所有上游连接共享最多2个并发建连和0.25秒开始间隔，故障按1/2/4/8/16/30秒退避，稳定30秒才重置。
A每5秒输出连接、队列、发送数及离线丢弃数；B每5秒输出已鉴权分片、行情数、队列和延迟。

需要先用50币验证时，给两机都传入同一份50币文本：A的 `--symbols-file`、B探针的
`--symbols-file`。不要只在A截断币池却让B验证完整币组。正式Trade使用它自己的完整配置币池。
两条链路分片按上游组号固定分配，同币事件始终在同一TCP连接中按序传输。

## 切到Trade v2（内网）

只读探针结束后，A采集进程可以继续运行，期间它不会缓存行情等B恢复。
在B启动Trade的同一个shell设置：

```bash
export V9711_BOOK_SOURCE=relay
export V9711_DEPTH_RELAY_BIND=10.7.0.16
export V9711_DEPTH_RELAY_PORT=18765
export V9711_DEPTH_RELAY_SHARDS=2
export V9711_DEPTH_RELAY_SECRET_FILE=/opt/v9711-live/depth-relay.key
```

然后使用原有Trade启动命令。若用systemd，需要把这些设置放到该服务自己的环境配置里，
仅在交互shell执行export不会改变已经运行的服务。程序不会自动重启或修改你的服务配置。

relay模式在B继续订阅bookTicker（50币/组，一条批量SUBSCRIBE）和aggTrade（100币/组）。
relay与本机bookTicker各自保存更新ID、代次、缓存、重试水位和错误；一方断线不清空另一方。
从满足现有时效/有效性检查的盘口中选择交易所时间较新的报价，同时间按B接收时间选择；
不能用迟到但价格较低的旧盘口覆盖较新的反弹。tick/bid0仍按既有OR准入，估值仍仅用tick。
本机行情正常时，relay监听失败会独立重试，不再取消所有行情任务。
面板显示 `depth TCP: endpoint=tcp://10.7.0.16:18765`、监听、有效分片、最近有效接收年龄、转发P99及过期跳过数，
并单独显示本机bookTicker接收/处理数、有效币对和端点。错误标明来源relay或bookTicker，不能据单路异常判断全部行情失败。
订单仍用原有有效tick/bid0任一路满足的逻辑；ask0/ask量随事件保存，限价及准入规则不改。
估值和Signal价格镜像仍使用aggTrade，不把盘口价伪装成成交价。
回到原模式：设置 `V9711_BOOK_SOURCE=direct` 后按原流程重启Trade；不需要更改账本或warmup。

## 时效、顺序与断线

每条报价保存Binance E/T、原始u、A接收时间r、A实际发送时间x、上游组号/代次。
每条TCP独立递增seq；session、币组和组代次验证独立于本机aggTrade。
只转发买卖一档，不额外等待100ms，不逐笔写盘或打印行情。
sender最多合并当前已经排队的64帧写入一次socket，没有等待凑批的定时器；TCP_NODELAY启用。

B接收时计算：`source_age = max(0, B_now - min(E, T, A_received))`（统一单位）。
超过当前 `WS_ENTRY_QUOTE_MAX_AGE_SECONDS` 的合法有序报价不能充当当前快照；默认150ms。
若事件本身记录本入场bar触及原Signal限价，则进入独立触价事件路径（详见下节），不因150ms删除已发生的触价。
非触价旧快照只跳过并计数。
跳过时消耗该源更新ID，但不更新价格、时效或代次，不断开分片，不使其他币的有效报价失效。
原缓存仍按其原始时钟自然过期；后续更新ID更大的新鲜报价可以立刻恢复使用。
之后准入及发送前检查继续累计B本地单调时钟消耗，不在B重新获得150ms。
B真实接收时间仍单独保留，队列/处理延迟不混入跨机耗时；报价证据带 `quote_origin=depth5_relay`。
近价免二次价格比较继续保留；仅依靠转发报价通过的近价单额外检查原始来源授权的年龄和代次，
不重新读取或比较价格。源已断线/授权过期时，旧授权本身不能继续发单；此时重新读取当前有效来源，
只有新报价仍通过原限价和准入上限才能续发。无任何新鲜合格来源时仍拦截。
原本两路都通过的订单保留独立tick准入依据，双腿仍遵守任一腿通过整组通过的既有规则。
heartbeat只保活，不刷新任何币的报价。不得通过放宽时效掩盖链路积压。

价格必须有限且非负，完整有效盘口买一必须小于卖一；空边/零买量作为失效事件传递，
不能保留前一条有效报价。u重复或倒退不刷新时效，u允许跳号；不对前五档快照强套增量订单簿pu衔接。
A→B→A变价顺序保留；只沿用既有连续同买一价/有效性更新的轻量刷新。

A上游断线立即发送该组DOWN；B撤销该组代次和旧队列事件。
TCP断线、MAC失败、seq缺口、心跳超时或非法结构撤销该转发分片对应的组，其他分片、bookTicker及aggTrade保持独立。
每条转发连接的队列上限2048；满队列即中断该连接并明确计数，不能丢掉中间变价后仍声称连续。
离线期间不缓存/重放旧报价，重连先同步组状态再等待新报价。owner过载沿用现有撤销旧报价、继续排空连接的规则。
这提供故障可见和报价失效保护，不保证网络故障期间没有机会遗漏。

## 本地验证与性能

初版完整回归 `unittest discover -s tests`：997项通过，57.337秒。测试覆盖：真实模拟Binance WS到TCP到owner；
远端报价独立通过准入并登记/模拟发送双腿；ask保留、A→B→A、空量失效、重连组隔离、重复u、
时钟/过期拒绝、MAC篡改及跨连接重放、身份错误、seq缺口、转发过载、监听失败和停止清理。
落盘延迟200ms后，原本近价通过的转发双腿单两张都不发送；来源断开也使原授权失效。
所有网络测试使用回环/模拟行情，不连接真实交易接口。

性能工具 `tests.benchmark_depth_relay`：700币、前五档解析、签名、真实回环TCP、MAC验证及真实内存owner。
每档3轮、每轮2秒；下表为三轮中位数。源端与目标端在同一进程，CPU为两端加模拟消息生成之和；
没有策略计算、订单持久化或真实下单，不能当作腾讯云跨机延迟或完整Trade负载验收。

| 输入负载 | 实际接收吞吐 | A接收→owner P50/P99 | 两端CPU/单核 | B接收处理P99 |
| --- | ---: | ---: | ---: | ---: |
| 7,000条/秒 | 7,023条/秒 | 3.732 / 7.146ms | 26.65% | 39.6us |
| 14,000条/秒 | 14,064条/秒 | 4.585 / 14.767ms | 74.43% | 45.5us |

各档三轮发送/接收数量完全一致：每轮14,000或28,000条；转发/owner溢出、owner积压过期、源报价过期拒绝均为0。
连续相同价的报价由既有机制刷新，不要求每条都进入owner；变价事件必须保留。
Windows节流定时器使本次最大事件循环延迟中位数约16ms，应在Ubuntu两机复测，不能隐藏该差异。
原直连路径与基线551e2d9比较，不限速吞吐中位数42,031→41,941条/秒（约-0.21%），P50均16.9us。

```powershell
& D:\program\python.exe -B -m tests.benchmark_depth_relay --rates 7000 14000 --seconds 2 --repeats 3
& D:\program\python.exe -B -m tests.benchmark_ws_diagnostics --baseline 551e2d9 --rate 14000 --seconds 2 --repeats 3 --unpaced
```

延迟分位数来自有界近期样本；跨机forward延迟依赖两机时钟同步。
轻微负forward延迟单独计入 `negative_forward_delay`，不能当作链路负耗时或速度提升。
`forward_clock_warning` 标识近期样本含负值，原数值保留；两机chrony/NTP同步也不能证明它们绝对同时。
`listening` 表示接收端实际在监听；`last_frame_age_ms` 为最近通过MAC/序号验证帧的本机年龄（包括心跳），
`last_accepted_age_ms` 为最近被行情层接纳报价的本机年龄，心跳不能刷新它。
`last_stale_quote`/`last_disconnect` 记录最近过期报价及连接失败；所有诊断均放在汇总，不逐条打印行情。
100ms是Binance更新周期，不是保证100ms送达，更不能恢复两帧之间未被深度流覆盖的瞬时触价。

## 内网未接通时的排查

采集端的 `connected=False` 表示转发TCP尚未通过鉴权，并不表示上游depth5断线。
`offline_discarded` 是链路离线时没有转发的报价数量；离线时不缓存旧行情等待重放。
`TASK_CANCELLED` 是任务退出清理；若前面有 `^C`，则是Ctrl+C触发。采集端没有自动运行时限。
交易机接收探针的 `--seconds` 到期只关闭该端监听，采集端会继续重连，不会因此自动退出。

先在交易机10.7.0.16运行接收探针，确认出现 `depth relay listening`。保持探针运行，再分别检查：

```bash
# 交易机10.7.0.16：必须能看到10.7.0.16:18765的LISTEN
ss -lntp 'sport = :18765'

# 采集机：只检查TCP能否建立，不代表完成行情鉴权
nc -vz -w 3 10.7.0.16 18765
```

无LISTEN表示接收程序未运行、已退出或监听了不同IP/端口；先检查接收端启动输出。
有LISTEN但nc仍超时，继续核查两机VPC互通、TCP18765安全组及主机防火墙。
nc成功后才检查共享密钥、两端相同的币组配置及分片数。nc短连接本身会造成一条无HELLO的接收日志，属于这次端口探测。

采集端失败日志现在明确包含目标、`stage`、`elapsed_ms`、TCP是否已连接及是否已鉴权：

| stage | 对应操作 |
| --- | --- |
| TCP_CONNECT | 建立到交易机的TCP；此处超时优先核查监听、路由和防火墙 |
| CHALLENGE_READ | TCP已通，等待行情接收协议挑战；确认对端端口属于接收程序 |
| AUTH_WRITE | 发送鉴权请求；写入等待限制为5秒 |
| AUTH_ACK_READ | 等待鉴权回执；同时查看接收端的密钥/币组拒绝日志 |
| STREAMING | 已鉴权，检查后续断线原因、报价时效和接收端日志 |

新增日志只出现在连接状态变化、5秒汇总和退出时，不逐条行情记录。
进程退出前会打印 `depth relay stopping reason=signal:SIGINT/SIGTERM` 或主任务异常堆栈；
内部关键任务异常退出/意外取消会标出具体分片或上游组，不再留下一个缺少关键任务的表面存活进程。
离线测试覆盖五个连接阶段的超时重试、SIGTERM退出原因、内部异常原始堆栈及关键任务意外取消。
公网扩展测试覆盖公有目标地址CLI、精确来源名单与默认私网策略、Trade环境配置，以及模拟公网来源
经过真实HELLO/MAC/seq/owner路径；错误来源或错误密钥均不得改变行情代次。没有连接真实公网接收服务器。

## 2026-12-04过期报价导致分片断开修复

生产日志确认：一条报价年龄150.005ms（阈值150ms）会触发旧接收器TimeoutError，关闭整个分片，
随后发送端退避可达30秒，使多个币的bid0同时不可用；这属于接收策略错误，并非全部Binance WS连接断开。
修复为单条过期报价只跳过，保持150ms有效期，同时在relay模式恢复本机bookTicker独立订阅。
新增验证覆盖过期帧后同一真实TCP连接继续接收新报价、同分片其他币不被撤销、旧更新ID不能重放刷新，
以及两路盘口断线隔离、按交易所时间选择新报价、所有来源过期仍拦截、模板变化重放各来源和发单前切换有效来源。
测试均在本机临时目录与回环连接运行，未部署或操作生产Trade。
本轮完整回归1009项通过，52.344秒；语法检查与`git diff --check`通过。

混合压力检查增加`--local-book`：在700币、真实回环TCP转发同时，注入相同速率的bookTicker，
每条owner回调执行实际准入报价选择。两档各两轮，每轮2秒；包括两端、模拟消息生成及owner的同进程CPU，
没有真实交易、订单持久化或远程网络，因此不能当作完整实盘耗时。

| 每路目标速率 | 实际转发速率 | 实际总接收速率约 | A接收→B owner P99范围 | B接收处理P99范围 | 溢出/过期/断线 |
| --- | ---: | ---: | ---: | ---: | --- |
| 7,000/秒×2路 | 6,995～7,045/秒 | 14,000/秒 | 10.99～18.15ms | 55.5～58.3us | 各轮均0 |
| 14,000/秒×2路 | 12,075～12,088/秒 | 24,160/秒 | 21.55～21.59ms | 53.9～60.8us | 各轮均0 |

第二档模拟输入与接收共占约98.5%～99.7%单核，未达到28,000条/秒总目标，不能称为该负载通过。
每轮发送数和接收数相等；相同价刷新沿用原机制，owner事件数不要求等于报价数。
该结果仅说明混合内存选价没有新增定时等待；实际Ubuntu三路订阅及完整Trade仍需观察owner/落盘耗时。
原直连收行情到空owner回调与29dbeea交错各两轮对照，吞吐分别38,413/41,123与40,239/41,397条/秒，
P50均约17～18us，未见该路径速度回退；不包含真实网络或完整策略计算。

```powershell
& D:\program\python.exe -B -m tests.benchmark_depth_relay --rates 7000 14000 --seconds 2 --repeats 2 --local-book
```

## 本bar触价事件、报价时效与持续监听

用户进一步要求：不能因后续反弹、150ms或等待下一条行情而遗忘已经观察到的本bar原限价触价。
因此将两种用途分开：最新有效快照用于当前选价/估值/距离比较；真实触价事件用于原限价挂单。
普通订单的事件交易所时间与当前时间均须属于原入场bar，且匹配原plan_key、限价及现行候选。
只对已触及原限价的事件保留这项授权；尚未触价的常规1.85%预挂准入仍按现有报价检查。
这不是价格改善回测或补记过去成交：仍向交易所发送原固定限价，是否成交看真实回报，原bar结束立即失效。

接收器可将迟到但经过MAC/序号/代次校验的触价单独送入owner，绝不拿它覆盖latest/估值或刷新连接报价年龄。
同一流中迟到且时间早于latest的触价同样保留；较新反弹的当前缓存不被回滚。
已观察到的触价不会因之后的来源断开而被抹去；未经校验的帧、其他bar、已撤回计划及非法价格仍不具备授权。
持久化后发送时复核原bar/身份/账户/容量/Signal有效期，触价证据不再被150ms快照门槛二次拒绝。
原NEW+BASE共用准入与batch不变；已接单/未知CID不会重发，未实际发送的本地暂时拦截可在维护轮中重试，
每轮最多8个缓存币对，不要求下一条市场行情才能继续。缓存只在本次进程内保留，不从磁盘回放旧行情。

发送端也移除了“排队超过150ms即抛异常关闭TCP”的分支，改为记录`late_sent`并保留原时间戳有序发送。
TCP监听与连接分别管理：单连接断开只结束其handler，接收端继续accept；监听socket意外退出则被发现并自动重绑。
来源断开后的行情重连仍沿用已有分组重连；停止信号、鉴权/协议失败及实际传输错误与单条行情迟到严格区分。
接收队列仍有界，物理断网/队列溢出不可能承诺每次成交；不得声称下一次行情必然及时。

`admission_quote_expired` 表示超出本地报价时效，不等于没有订阅。每秒4次意味着250ms间隔，
150ms门槛必然存在时效空档；转发还累计交易所E/T、A接收、传输与B本地处理耗时。
逐币面板现在分开列出tick/bookTicker/relay的有效年龄与“未收到/断线/超时”原因；已有本bar触价则展示保留的原限价授权。

本版最终完整回归1018项通过，61.264秒；语法检查与diff检查通过。新增9项覆盖真实迟到触价双腿发送、
反弹/断线不抹除观察、同一流迟到触价不回滚估值、队列及落盘延迟、过bar/撤回失效、账户恢复无需新行情重试、
报价年龄诊断、真实监听关闭后重绑及发送端旧帧不断线。全部为临时目录、模拟交易及本地回环验证。
runtime build为`20261204-dual-relay-touch-v19`，更新后两端都须重启对应进程。

普通接收路径与3495ec7交错各3轮：吞吐中位数40,420→38,900条/秒（约-3.76%），P50为17.4→18.3us；
P99中位数27.4→41.3us。触价判断及证据字段有小幅开销，不能称为完全零成本。
混合测试每路7,000条/秒两轮接收完整且无溢出/过期，A接收→owner P99为11.47～12.00ms；
每路14,000条/秒时实际每路8,832～12,091条/秒、P99为20.40～39.39ms，存在本机负载波动且未达到目标，
不作为28,000条/秒实盘验收。该基准仍包含两端及模拟生成的同进程CPU，不含真实账户/订单落盘。

## 报价年龄与最近收报诊断修正

旧逐币诊断优先读取`latest_ingress`，只在从未有过当前缓存时查看relay超时记录。
因此已有缓存8秒未更新、期间一直收到超时报价时，面板只显示约8000ms，无法分辨持续收报与收报中断。
这不是已证明的8秒网络延迟，也不足以断言连接正常。

新增有界、仅诊断用途的拒绝收报记录，涵盖relay超时/触价观察、重复或旧updateId、交易所时间倒序及源时间拒绝。
面板分别显示缓存年龄、最近本币消息距今、该消息到达时源龄和处理结果。
relay携带原始A接收/发送和B接收时钟时，另列交易所→A、A排队、发送→B三个分段；跨机器差值含时钟误差。
只有已进入相应解析/校验分支的币对消息计入此诊断，不把socket心跳、订阅ACK或其他币行情当作本币刷新。
新报价被接纳后展示该新收报；被拒绝的报价不更新当前价格、有效期或代次，也不产生额外owner事件。
同价新updateId仍先刷新缓存时间再合并唤醒；面板15秒刷新不会改变行情接收频率。
relay延迟分位数同时纳入超时未采纳的合法有序报价，修正此前该早退分支漏计慢帧的问题。

更新只需要交易机Trade拉取并正常重启；协议和行情机订阅方式没有变化。
六项新回归覆盖8秒旧缓存与5ms前迟到收报并存、首次迟到不能伪装未收到/有效、重复ID持续收报不刷新报价授权、
新同价行情刷新时间且不增加owner唤醒、迟到tick不覆盖新价格，以及超时帧仍计入延迟分位数。
本轮相关168项回归通过（5.626秒），语法与`git diff --check`通过；未连接生产服务器或执行真实交易。
