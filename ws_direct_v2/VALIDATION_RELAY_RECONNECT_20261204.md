# relay 同会话重连接替（2026-12-04，dual v22）

## 已确认的故障

交易机13:59的TCP快照显示，旧relay连接有约3.2～3.3MB内核Recv-Q。
新连接只交换挑战与HELLO（83/235字节），随后被拒绝。
日志明确记录`another producer already owns this relay shard/session`；行情机只有一个采集进程。
13:54旧连接与14:00恢复连接使用同一session `007a043224f64fc5a1e14dfda7c1cd86`。

代码将“分片已有连接”一律当成重复生产者；旧连接的未读数据导致EOF不能及时被应用发现，
于是同一采集进程重连也无法接入。这是确定的恢复故障。内核积压同时证明B侧消费不及时；
现有证据不足以把原始消费瓶颈归因于某一把锁、CPU或网络重传。

## 修改

- 完整来源IP、挑战应答HMAC、协议版本、分组指纹、分片及session校验后，
  相同session可以接替相同分片的旧连接；不同session在仍有活动连接时继续拒绝。
- 接替和分片代次撤销之间没有异步等待。旧transport立即abort，旧任务取消；
  旧finally只在自己仍是当前owner时才撤销代次/删除分片。
- 新连接重新接收UP及新行情，独立初始化逐帧序号和update-id状态。
  旧排队普通报价失去实时准入资格；现有同bar原限价真实触价观察规则继续沿用。
- 不修改上游订阅、心跳、缓存/队列容量、150ms时效、订单或策略规则。
  没有自动连接生产服务器、部署、重启Trade或执行订单。
- 每条活动连接增加`channels`诊断：分片、peer、当前接收阶段、最近帧年龄、
  asyncio读缓冲字节数与transport是否正在读取。它不代表内核Recv-Q；仍需结合`ss`。
  字段只读、不刷新行情时间；帧路径只更新固定大小的连接状态，不增加逐帧日志。
- `reconnect_handoffs`/`last_reconnect`记录接替次数、两端旧新peer、时间、旧应用缓冲字节数。
  关闭旧失效连接不等于补回未读历史数据；不声称零漏报或已解决全部接收性能问题。

## 离线验证

真实本地TCP回环覆盖：旧socket保持打开时同session重连立即获得ACK；旧任务退出后新owner仍存在；
旧普通报价撤权，新连接低update-id的新一代报价正常接入；连续接替不残留owner；
另一relay分片及本机tick/bookTicker不受影响；错误密钥、错误分组、不同session不能抢占。
所有测试仅使用临时目录、本地socket和模拟行情，无交易所请求或真实订单。

本机验证：relay专项43项通过（1.879秒），完整1040项通过（62.421秒）；
修改的Python文件编译检查与`git diff --check`通过。

```powershell
& D:\program\python.exe -B -m unittest discover -s tests -p test_depth_relay.py -q
& D:\program\python.exe -B -m unittest discover -s tests -q
```

## 用户更新并重启交易机Trade后检查

本次仅需更新B交易机接收端；A采集机协议不变。保留原有relay配置，核对Trade运行标识为
`20261204-dual-relay-reconnect-v22`。正常运行不要求持续重连，计数为0也正常。
复现同会话重连时应出现`depth relay reconnect handoff`，旧peer退出不应使新peer失去活动资格。
不同session的重复采集仍会被拒绝，不自动抢占另一个生产者。

```bash
cd /opt/v9711-live/cloud/ws_direct_v2
/opt/v9711-live/cloud/.venv/bin/python -B - <<'PY'
import json, time
from pathlib import Path
for _ in range(5):
    d=json.loads(Path('var/state/execution_feedback.json').read_text(encoding='utf-8-sig'))
    w=d.get('ws_direct') or (d.get('entry_diagnostics') or {}).get('ws_direct') or {}
    r=w.get('depth_relay') or {}
    print(json.dumps({'clock':d.get('clock_utc'), 'book_received':w.get('book_received'),
        'active_shards':r.get('active_shards'), 'handoffs':r.get('reconnect_handoffs',0),
        'last_reconnect':r.get('last_reconnect'), 'channels':r.get('channels')},ensure_ascii=False),flush=True)
    time.sleep(3)
PY
ss -tinp state established '( sport = :18765 )'
```

如果内核Recv-Q再次长期维持MB级，将同期`channels.phase`、`stream_buffer_bytes`、
WS库帧积压/循环延迟、CPU及线程栈一起保存；面板刷新时间是快照时间，不是逐帧追踪。
`waiting_frame`也可能只是循环下一次未获调度，不能单凭这个字段断言网络没有数据。
现有7.94秒历史分段不会被新版本改写，也无法仅凭修复后的当前计数恢复当时线程栈。
