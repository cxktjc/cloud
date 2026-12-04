# dual v25：relay 独立接收循环

基线 `5ab5ead`，运行标识 `20261204-dual-relay-isolation-v25`。

## 生产证据与未成交归因

15:57 入场 bar 的占用列表是 15:59:26 首次拦截的历史快照，不能当作随后仍被占满的当前状态。
XPIN BASE 在快照后约 94ms 已登记，15:59:26.745 发单；15:59:27.129 又发起换出 XPIN，
替换候选 GOAT。旧距 1.8422%、新距 1.7242%，改善 0.1180 个百分点。
BEAMX BASE 在 15:58:01.972 发单，15:58:07.462 为 ENSO 发起换出，随后为 XNY 登记替换；
发起时旧距 2.0594%、新距 1.9577%，改善 0.1017 个百分点。实际撤单发送为 15:58:17.672，
距本机接单确认约 15.68s，仍执行 15 秒最短保留。

两笔最终零成交且因轮换撤单；仅凭这些订单记录不能证明它们在有效委托期间曾有可成交机会，
也不能证明保留后必然成交。需要真实 NEW/CANCELED 终态与逐笔成交窗口才能进一步区分。
本次不调整换单改善门槛、15 秒保留或任何订单/仓位规则。

早先 v23 面板还记录了 relay 发送至 B 应用取帧约 82 秒和大量过期报价。
后来 NTP 和 TCP 小队列快照无法还原早先拥塞的具体位置；不能把新快照直接用于否定旧记录。
v24 的 16:11:00～16:11:06 连续反馈仍显示恶化：有效报价 +1,094、过期 +7,500；
最后 3 秒有效 +4，发送至取帧 P99 从约 199ms 增至 2,412ms。
证明该时段 relay 内容持续迟到，但延迟段还包含 A 内核、TCP、B 内核及应用缓冲，
不能单独据此精确归因于网络或某一个函数。

## 工程修改

- relay 的 TCP 监听、鉴权、逐帧解码和盘口缓存更新，迁入 `direct-relay-tcp` 独立线程/事件循环。
  本机 aggTrade/bookTicker 继续使用 `direct-market-ws`；订阅及启动间隔保持原值。
- 策略及订单仍只有原来的 owner。沿用线程安全的盘口锁、QuoteQueue、代次及各来源 fencing。
  不减少帧、不合并触价/反弹，不跨线程共享 asyncio Event；父循环用线程安全通知停止子循环。
- 接收任务保留绑定失败重试、认证、重连接替和断线失效；父任务取消或 Trade 关闭时，
  停止子循环、关闭监听和客户端并等待线程退出。异常退出仍会报告，不能静默丢失接收器。
- relay 循环独立测量调度延迟，面板及反馈增加 `receiver_thread`、`receiver_loop_lag_max_ms`。
  接收线程栈采样指向实际 relay 线程；本机 WS 的循环统计不会覆盖它。
- `scripts.inspect_market_ingress` 一次输出 build、帧龄、源龄、最近有效报价年龄及过期计数。
  “正在收帧”与“正在收到有效报价”分开核对。

两个 Python 线程仍共享 GIL；该改动隔离事件循环的就绪队列及 WS/TLS 回调争用，
不等于有两个独立 Python 计算核，也不能直接消除所有调度、网络或跨进程延迟。

## 验证

新增回环 TCP 生命周期测试覆盖独立线程实收、触价/反弹顺序、绑定失败恢复、
启动期间取消，以及真实 Market.start/close 同时退出两路接收循环。
原 relay、双来源 fencing、轮换和全部订单规则测试继续参与完整回归。
完整回归 **1,061 项通过**（55.309s）；相关 Python 编译及 `git diff --check` 通过。

`tests.benchmark_relay_isolation` 使用独立生产线程模拟行情机，真实回环 TCP、鉴权、HMAC、
解码及盘口更新。B 本机循环执行 4 轮、每轮 64 个各占约 4ms 的 CPU 回调，模拟繁忙就绪队列。
每轮对照发送 1,200 帧、目标 1,200 帧/秒，三轮交错顺序，Python GIL 切换间隔 1ms。
这不是实测生产 WS/TLS 负载，不包含交易所、订单 owner 或服务器网络。

| 轮次 | 共用循环转发 P99 | 独立循环转发 P99 | 共用过期帧 | 独立过期帧 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 514.908ms | 187.393ms | 140 | 24 |
| 2 | 513.994ms | 263.411ms | 116 | 32 |
| 3 | 514.645ms | 184.553ms | 113 | 38 |

两版三轮均对齐全部 3,600 帧，无队列溢出；源龄超限仍按原规则拒绝，不能把接收完整等同于
全部报价可用于发单。新方案仍有 94 帧超限，因此不能据此承诺 150ms 内处理或零漏单。

本机复现：

```powershell
& D:\program\python.exe -B -m unittest discover -s tests -q
& D:\program\python.exe -B -m tests.benchmark_relay_isolation --output var/relay_isolation.json
```

## 交易机更新后检查

仅更新并沿用现有 relay 环境变量重启交易机 Trade，行情机协议及进程不需改变。
确认 build 为 v25、`relay_receiver_thread=direct-relay-tcp`，连续观察源龄/转发 P99、
有效及过期计数的增量、最近有效报价年龄和逐分片缓冲；不以 active_shards 单独判断正常。

```bash
cd /opt/v9711-live/cloud/ws_direct_v2
/opt/v9711-live/cloud/.venv/bin/python -B -m scripts.inspect_market_ingress --samples 5
```
