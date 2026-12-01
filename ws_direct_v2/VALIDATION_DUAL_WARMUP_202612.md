# 2026年12月本地 warmup 更新

仅更新月度分位数配置，未改变Signal/Trade交易逻辑，未操作实盘。

- 数据来源：本机MySQL `binance_futures.klines_3m`，仅 `is_closed=1`，读取边界为 `2026-10-30 00:00:00 <= open_time_utc < 2026-12-01 00:00:00`；包含两天特征预热，阈值池只取11月事件，不使用12月数据。
- 使用冻结参考 `fastload.load_month` 和 `config_c_maxret.qv20_feature/pool_sample`，BASE偏移3%、NEW偏移2.5%、池价参考bar_open、月序种子17、原固定池尾段规则。未修改参考源码或旧缓存，未执行策略收益回测。
- 19个本地读取进程；658个历史币对，11月实际有数据657个；14,400根月内3m时间格，960根预热格，无重复、无偏移、无全市场整根缺失。最后真实bar open为2026-11-30 23:57，close为2026-12-01 00:00 UTC。单币缺失沿用原参考处理。
- 原202506至202610共34个池文件的SHA256逐一与原11月配置核对一致。新11月池BASE为9,594个样本、NEW为14,313个样本；与旧17个月拼接，总样本BASE=173,956、NEW=264,635。
- 202612阈值：BASE q20=61878.608043600005，NEW q08=13365.253198240001。训练18个月，截止排除边界2026-12-01 00:00 UTC。各池样本数和SHA256已写入配置。
- 原202611配置逐字段比较保持一致；实际 `DualWarmup.for_bar` 成功读取11月和12月，202701仍返回缺月，不沿用旧阈值。
- `python -B -m unittest tests.test_dual_features tests.test_dual_signal -q`：12项通过；实际解释器为 `D:\program\python.exe`。

本地构建脚本、完整11月池、原配置备份、数据登记和合并产物位于忽略目录 `var/validation_v2/warmup_202612/`（脚本为上级 `build_warmup_202612.py`）。参考源码SHA256：

- fastload.py：abb358bf968987d06a520bc66c2e55db8a36b5cb6790ce33f7247bdfac25401f
- lib/config_c_maxret.py：835b3119556f2bdde57b2ce46ad546181a23c0d49034175da1c7b2195ee133a1

远端只需同步JSON；已有Signal读取器按文件变化重载，96根历史数据需求不变。未部署、未重启远端服务。
