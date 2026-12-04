# 接收循环调度与缓存统计口径（2026-12-04，dual v23）

## 这屏数据能说明什么

用户的v22快照显示总接收10,882条/秒，owner队列0、过载丢弃0；行情owner处理P95 0.306ms、
最大4.984ms，维护最大49.055ms，接收循环10秒最大调度延迟201.777ms。
owner队列0不能证明TCP/WS库缓冲也为0；这两个阶段需要各自诊断。
503/514这组数量来自估值/缓存视图，不能称为逐币150ms准入通过。
tick及本机bookTicker的缓存可用检查包含原60秒价格上限；relay仍需额外通过总源龄150ms检查。
代码原来使用同一组数量标为“OR准入有效”，属于展示口径错误。

LYN relay示例：到达时源龄109.5ms，加上应用收报后经过172.8ms，等于当前缓存源龄282.3ms。
其最近一包发送→交易机1.3ms；不能把282.3ms全算作这段传输耗时。
SPACE relay的850.4ms同理约等于56.6ms+793.7ms。
这些最近一包分段不能证明期间每条包都快，也无法区分之后上游单币静默和分组消费停顿。

BookTicker官方描述是买卖一价量变化时实时更新，而非固定逐币心跳；
depth5的100ms是更新速度档位，不是对本机每币收报间隔的实测保证。
因此必须用当前/峰值WS库积压、每组最近帧时间、TCP Recv-Q及relay分片缓冲共同判断。
[官方盘口流说明](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public)。

## 修改与边界

此前每条WS连接和relay分片只在处理64帧后`sleep(0)`。当多个连接同时已有缓冲时，
每个任务可以连续处理一整批，其他连接、relay和循环定时器的等待会叠加。
改为每条连接连续处理约1ms或达到64帧时主动让出循环，以先到者为准；使用高分辨率perf_counter。
1ms是协作调度检查点：单个回调、线程/GIL抢占和下一次获调度仍可能更久，不是硬实时承诺。
已有消息继续按原顺序读取、解析、鉴权、更新和判定，没有缩小队列、筛掉跨价或改动同价合并规则。
本次修改交易机relay接收器及共用tick/bookTicker消费循环；行情机自定义depth5采集循环不变。
心跳、订阅组、150ms准入、同bar迟到真实触价、持久化、订单及风控规则均沿用。

底部统计改为“报价缓存可用”，附带准入必须逐币复核的说明。只改文字，不增加全池扫描。

## 离线测试

`test_receive_fairness`使用虚拟处理时钟证明耗时帧后其他任务能在64帧之前获调度，
廉价帧仍在64帧上限前让出；tick和bookTicker各128条穿越/反弹全部按顺序进入实际owner。
relay测试经真实本地TCP/HMAC发送128条交替报价，验证同样的提前调度及逐条顺序。

调度改动完整1043项通过（53.905秒）；新增冻结时钟和线程栈诊断后完整1046项通过（53.581秒），
修改文件编译检查及`git diff --check`通过。
没有生产连接、真实订单或账本修改。

## 压力对照

基线`fcd2108`，13条bookTicker加7条aggTrade，647币，共20个实际消费协程。
每条512帧，每轮10,240帧，真实JSON解析/缓存/owner；上游socket为内存模拟已缓冲突发。
循环每1ms安排探针，测它实际恢复执行的额外等待，不能称为网络时延。
每个版本各3轮，交错先后顺序；所有帧均处理，owner无超时、无溢出。

| 工作量 | 原版探针最大等待（三轮） | 修改后（三轮） | 吞吐中位数，条/秒 |
| --- | --- | --- | --- |
| 实际解析/缓存/owner | 69.143 / 71.867 / 65.058ms | 34.459 / 32.747 / 32.964ms | 37,897 → 38,287 |
| 每帧额外模拟40μs CPU | 172.103 / 171.663 / 173.134ms | 40.984 / 40.735 / 40.942ms | 14,853 → 14,544 |

额外40μs是明确的合成负载，用于验证处理较重时64帧批量的调度影响，不是测得的生产单帧成本。
它改善突发条件下的调度等待，不增加CPU总容量；复杂回调条件下吞吐中位数约下降2.1%。
两机网络、TLS/WS实际帧重组、生产账户和反馈线程/GIL竞争不在此对照中。
无法据此断言用户201.777ms完全由64帧批量引起，也不能保证生产消除150ms超时。

```powershell
& D:\program\python.exe -B -m tests.benchmark_receive_fairness --output var/fairness_fast.json
& D:\program\python.exe -B -m tests.benchmark_receive_fairness --processing-us 40 --output var/fairness_costly.json
& D:\program\python.exe -B -m unittest discover -s tests -q
```

另执行真实TCP转发兼本机bookTicker每路7000条/秒、1秒的集成压力测试：两路均收到7000条，
各决策4900条（原同价去重复机制继续生效），无owner溢出、无队列超时；
relay源接收→交易机接收P99 12.378ms，循环探针最大延迟14.846ms，两分片保持连接。

## 用户更新后的定位

仅需交易机按原relay配置更新并重启Trade，核对运行标识`20261204-dual-receive-fairness-v23`。
持续观察接收循环最大延迟、owner队列、WS库缓冲、relay channels以及TCP内核Recv-Q。
`channels.stream_buffer_bytes`只表示asyncio应用读缓冲，不表示内核Recv-Q。
如果仅某币长时间未收报，同时所属分组持续收报且缓冲没有积压，优先核对该币上游事件；
若分组持续有积压，则继续定位该分组的消费耗时及线程阻塞，不能用全局healthy替代。

## 后续生产证据与取时纠正

用户14:38:57快照中，relay shard1的应用缓冲223,747字节且transport_reading=false；
14:39:00两分片缓冲147,989/94,623字节，均暂停继续读取。连接仍在；
这是应用读缓冲反压，不能只看owner队列0，也不能单凭两个快照确定持续拥塞程度。
此前临时检查脚本用“现在减反馈中last_wire_received”得到约2.8秒，混入了反馈文件滞后。
新增每连接`sampled_at_epoch`及`last_wire_age_ms`：在生成快照时用同一单调时钟冻结年龄，
与读取文件的时间分开。旧反馈没有该字段时不反推一个看似精确的实时年龄。

外部`asyncio pstree/ps`未获取到接收线程栈。现在读缓冲超过16KB且transport暂停时，
每轮relay反馈最多采样一次`direct-market-ws`线程的Python代码位置（最多32帧），
写入`receiver_stack`，只含文件、函数、行号及采样时间，不复制locals、不逐条行情记录。
使用`sys._current_frames()`读取现存线程，不新建采样线程、不向交易进程发送信号。
采到的瞬间也可能已回到事件循环等待，不能据一张栈证明从未发生阻塞。

更新后使用以下只读命令，输出包含反馈年龄、冻结帧龄、relay分片缓冲及有反压时的线程栈：

```bash
cd /opt/v9711-live/cloud/ws_direct_v2
/opt/v9711-live/cloud/.venv/bin/python -B -m scripts.inspect_market_ingress --samples 3
```

WS库pending_frames为null表示未采集，不能解读为0。需要该库缓冲证据时，按原启动配置加
`export V9711_WS_INGRESS_CLOCKS=1`再启动Trade；该选项保留原有可选逐帧诊断开销，默认不自动开启。
