# 3m普通单到期批量撤单：v46

基线`3fb7173`，新运行标识`20261211-dual-bar-expiry-batch-cancel-v46`。
只修改交易机工程实现；未连接交易账户、部署、重启服务或修改Signal/行情机。

## 官方接口和调用

[Binance USDⓈ-M Cancel Multiple Orders](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/rest-api/trade#cancel-multiple-orders)
于2026-12-11核对：`DELETE /fapi/v1/batchOrders`，必须指定一个`symbol`，
`orderIdList`或`origClientOrderIdList`最多10个；不是跨币对全账户批量撤单。
本实现使用本策略精确`origClientOrderIdList`，例如同币的NEW/BASE两张CID：

```text
DELETE /fapi/v1/batchOrders
X-MBX-APIKEY: <key>
Content-Type: application/x-www-form-urlencoded

symbol=...&origClientOrderIdList=["exact-new-cid","exact-base-cid"]
&timestamp=<current-ms>&recvWindow=5000&signature=<HMAC-SHA256>
```

以上展示参数语义，真实请求先紧凑JSON编码CID数组，再对实际表单编码字节签名。
使用现有签名REST helper，5秒请求超时；没有新增HTTP依赖或账号配置。
测试使用假密钥和mock的`urlopen`验证中文币对、表单编码、签名与实际发送字节一致，未调用真实接口。

## 执行规则

- 只对**普通挂单原3m bar到期**使用该批量路径；并不批量清空整个币对或账户。
- owner先收集精确取消任务，再由既有NetworkIO按同币最多10张合批。
  不同币连续串行，一次最多一个到期HTTP批请求在途，不再套普通撤单的1.5秒静默期。
  处理完上一批逐CID回包后再发下一批，先释放占普通名额的到期组，再排换单旧组。
- 已排队但未发的普通撤单到期后就地升级；正在执行的原CID不重复发送，
  同币另一个请求仍等该币在途请求/回执结束，其他币的到期批可以继续。
- 第一次进入到期状态可越过bar前普通撤单失败留下的重试计时；同一到期任务失败后仍保留原5秒重试，
  不每帧重试。不把UNKNOWN、超时或`-2011`当作已经撤掉。
- 正常未到期换单/撤回继续15秒最短挂单保留及响应后1.5秒间隔；
  Signal腿到期、持仓/敞口及平仓等原有优先撤单规则保留。
  仍有效的已确认NEW补挂不会随普通BASE到期一并撤掉。
- 不改变有效8组、独立待撤8组/普通物理最多32个CID、独立3张补挂及实际4腿/3倍风控。
  只有该CID的真实终态才释放其身份/名额，批请求提交并不等于撤单成功。

## 回包和账本安全

每个CID仍是独立任务和owner回调，批量仅合并网络请求。回包按CID匹配，不能按数组顺序分配。
symbol及已有orderId冲突、重复回包、缺成员、负错误码、缺失/非法/超出注册量的累计成交量均保留原CID。
即使同一回包带`CANCELED`字段，负错误码也不能冒充成功。整批超时保留全部成员。
新成交量按原精确账本累计；正成交但缺均价沿用`FILL_PRICE_PENDING`，补齐成本前不释放身份。
已填满且未发的取消成员从队列剪除，不再对该CID发批量取消。
未拥有的CID不进入批请求。急迫风控可将未发到期成员升级为原单单优先通道，不重复执行批元数据。
同步/once后备模式也按同币合批且不套普通静默期，但同步模式的网络等待性质不变。

## CPU及速度边界

没有新增线程/线程池，没有每条行情全市场扫描，没有主线程网络等待或worker间隔sleep。
复用已有至多19个网络worker，一个到期HTTP请求最多占用其中一个；其他币的新单/平仓维持独立网络通道。
合批只扫描有界取消队列，回包匹配最多10个成员；不在每帧写历史统计。

8个币对各NEW/BASE两张时，请求从16次变为8次，并移除原逐张间隔造成的人工等待：
原16次全部采用普通间隔时，15个请求间隔本身累计22.5秒，尚不含网络耗时。
这只是取消调度等待的计算，不是实测实盘提速幅度。
实际撤完耗时仍包含各批网络往返、HTTPS建连和owner回执处理；某批超时仍可能等待该请求截止，
不能承诺任意网络状况下固定毫秒撤完。主线程在这些等待期间仍能处理行情。

## 测试结果

统一使用`D:\program\python.exe -B -m pytest -q -p no:cacheprovider`，离线临时账本/mock网络：

- `tests/test_expiry_batch_cancel.py`新增26项通过：
  HTTP签名/中文编码、回包乱序、负错误码、部分失败、身份冲突/重复/缺失、非法数量、冷却不发请求，
  8组双腿在不推进假时钟时8批完成、单批在途、其他币平仓可执行、已运行普通撤单不重复，
  待撤中真实成交、缺均价保留、未发成员成交剪除、所有超时身份保留、同步后备，
  首次到期越过bar前重试、未拥有CID不发、风控升级、虚拟队列21个同币任务按10/10/1拆批、坏结果不杀worker。
- 到期、普通间隔、最短保留、有界换单、补挂、Signal读取保留和成交证据七个文件：**98通过，9.27秒**。
  六个已有测试按本次明确的新到期规则更新具体预期，没有跳过/删除用例。
  原有普通非到期间隔和失败后间隔测试继续通过。
- 35个相关文件扩大回归：**624通过，10失败，38.31秒**。
  报价年龄/来源/有效性/恢复及既有面板/WS诊断断言9项，与v45记录一致；
  新纳入`test_network_wake_v11.py`发现另1项既有断言：静默期释放取消计划会唤醒一个worker安装计时器，
  测试期望完全不notify。该单worker定时器唤醒行为本次未改，没有声称全库全绿。
- `verify_rotation_baseline.py`用`3fb7173`覆盖全部本次修改的既有生产模块，
  包含NetworkIO和交易所REST helper，再跑这10项，**10项全部同样失败**，没有新增回归失败。
- `git diff --check`通过。XML/JSON证据在忽略目录`var/validation_v2/`：
  `expiry_batch_v46_focused.xml`、`expiry_batch_v46.xml`、`expiry_batch_v46_baseline.json/xml`。

测试只证明离线协议、身份、调度和记账行为，不代表完成生产网络延迟或长期CPU压力实测。

## 上线观察

只需后续按推送文档同步代码并重启Trade；本次没有自动推送或操作服务器。
面板运行标识应为v46；到期日志新增：

```text
dual expiry cancel batch symbol=... members=2 cids=<exact-new-cid>,<exact-base-cid>
```

出现成员错误时原CID保留，并记录`dual exact cancel pending cid=... error=...`。
面板撤单规则明确显示“普通单3m到期同币最多10张合批、跨币连续串行，不等1.5s”。
