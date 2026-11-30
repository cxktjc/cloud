# 最近真实行情的信号对照（2026-11-30 UTC）

结论：同币池、同阈值、同bar open基准下，信号候选和触价集合一致，固定相同竞争顺序后持仓模型也一致。
**当前默认previous_close模式与参考回测不完全一致。** 本次没有切换默认值、推送远端或部署。
此前766项工程/合成路径测试不等同于本次真实行情对照。

## 输入与方法

- 本地MySQL `binance_futures.klines_3m`，只读 `is_closed=1`；按币批量读有界时间，未连接交易所或服务器。
- 正式窗口：`2026-11-28 09:15:00 <= bar open < 2026-11-30 09:15:00 UTC`，48小时、960根3m。
- 加上96根特征warmup和8根退出尾段，读取 `2026-11-28 04:27:00 <= bar open < 2026-11-30 09:39:00 UTC`，699,048行。
- 数据库658币，当前实盘配置647币；主对照使用共同的647币，窗口内其目标格子没有缺失。
- 使用未修改的参考 `qv20_feature`、`prepare` 和 `config_c_exit_dual_final.simulate`；dvol依照参考pandas表达式单独计算。
- live侧执行实际 `completed_features`、`build_dual_candidates` 和 `DualModel`；另在隔离临时目录执行一次完整 `DualSignal.step`，发布内容一致。
- 每次生成候选只提供之前最多96根已完成bar及目标bar的open；当前bar的high/low仅用于事后核对触价，不作为生成候选的输入。
- 持仓模型双方空仓、初始100U、费率每侧0.0005，固定同样的币名排序；最后8根实际行情只处理退出，避免参考引擎的未来尾段保护影响比较。

## 结果

| 检查 | 结果 |
| --- | --- |
| 当月warmup与参考 `thresholds_used.csv` | 一致；17个月训练，BASE=61087.96776928，NEW=13524.11415814 |
| QV20 / dvol20 | 621,120个币×bar格子，容差外差异0；QV最大浮点误差1.49e-8，dvol为6.94e-18 |
| bar_open候选（币、bar、NEW/BASE腿） | 双方818,519条，集合差异0 |
| bar_open触价 | 双方140次，集合差异0 |
| 同初始状态、同排序的持仓模型入场 | 双方104笔，身份、时点、价格、数量差异0 |
| 同排序的持仓模型退出 | 双方104笔，身份、时点、原因、价格、数量差异0 |
| 当前默认previous_close候选成员 | 与bar_open成员一致 |
| 当前默认previous_close挂单价格 | 818,519条中487,835条不同；最大相对差异35.335689bp，即0.35335689% |
| 当前默认previous_close触价 | 142次；相对参考多4次、少2次，共6条不同事件 |

previous_close触价差异位置：

| UTC bar open | 币 / 腿 | previous_close相对bar_open |
| --- | --- | --- |
| 2026-11-28 22:39 | BANANAUSDT / NEW | 多触价 |
| 2026-11-29 08:21 | JCTUSDT / BASE | 多触价 |
| 2026-11-29 08:21 | NOMUSDT / NEW | 多触价 |
| 2026-11-29 08:21 | TOWNSUSDT / NEW | 少触价 |
| 2026-11-29 15:42 | ACTUSDT / NEW | 少触价 |
| 2026-11-29 17:15 | PARTIUSDT / BASE | 多触价 |

参考658币中未在当前配置内的11币为 AERGOUSDT、SOMIUSDT、SQDUSDT、STEEMUSDT、STMXUSDT、TONUSDT、TREEUSDT、TRIAUSDT、TROYUSDT、TURBOUSDT、TWTUSDT。
AERGO在窗口内没有行情，其余10币有完整960根；这些额外币在本窗口没有合格触价事件。不能据此将未来两个币池视为等价。

## 不能据此认定实际订单完全一致

将参考竞争顺序从固定币名排序改为参考seed=100，仍有104笔入场，但只有101笔入场身份相同，即3笔选择发生替换。
当前Signal模型采用固定币名顺序，Trade按WS到达及挂单预留竞争；参考则随机排列已经触价的候选。
所以即便改成bar_open，候选可对齐，也不能保证最终保留持仓与任一随机种子回测逐笔一致。

本次是实盘**信号代码**的真实历史行情回放，不是服务器实盘日志逐条对账；没有验证现网实际订单、成交延迟、手续费或持续运行中的原有持仓。
要严格统一研究/实盘口径，至少需统一价格基准、币池和竞争规则；实际成交仍有排队、滑点、部分成交、四槽订单预留及最低5U数量约束。

## 复现

在 `ws_direct_v2` 运行。下面空密码参数仅对应本机已验证的root连接方式，不应照搬为服务器设置；也可显式提供本地数据库参数对应的密码。

```powershell
& D:\program\python.exe -B -u -m scripts.validate_dual_recent --reference D:/0606/deliverables/v20106_independent_long_short_20261028/e802_config_c_mysql_20261112/dual_final_code_only_20261130 --hours 48 --mysql-password=
```

固定本次数据重跑，加 `--reuse-snapshot`，不再查询数据库。原始快照、逐项指标和查询范围保存在本地 `var/validation_v2/recent_dual/`，不入Git。
快照SHA256：`b25e0d004559a4e3e3273010dd9469c4aa1141207fbb7aa220cadeaee500eac9`。
参考退出源码SHA256：`bfa530d9b9bd6479e237bcdc21562a75a4659776ea45f518ccb5212cde71f0ce`。
