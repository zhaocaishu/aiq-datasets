# AIQ-Datasets

A 股量化选股数据工具集。用 `aiq-tushare` 将基础数据同步到 MySQL，用 `tools` 下的脚本采集 iFind 指数行情、导出研究数据集、处理分钟行情或检查 CSV。以下命令均在项目根目录运行。

[基础数据表说明](docs/基本数据.md) · [量化选股数据资产设计](docs/数据设计.md)

## 安装与连接配置

安装项目及 Python 依赖后，可以先查看 Tushare 任务和对应的表名。

```bash
pip3 install -e .
aiq-tushare list
```

`aiq-tushare` 和 `tools.export` 下的导出脚本读取以下 MySQL 环境变量。`TUSHARE_TOKEN` 用于调用 Tushare 接口。使用 Bash 时，可将配置加入 `~/.bash_profile`，然后运行 `source ~/.bash_profile`。

```bash
export AIQ_MYSQL_HOST='127.0.0.1'
export AIQ_MYSQL_USER='YOUR_USER'
export AIQ_MYSQL_PASSWORD='YOUR_PASSWORD'
export TUSHARE_TOKEN='YOUR_TUSHARE_TOKEN'
```

默认连接端口为 `3306`，数据库为 `stock_info`。可通过 `AIQ_MYSQL_PORT`、`AIQ_MYSQL_DATABASE` 覆盖默认值，通过 `AIQ_MYSQL_SSL_CA` 指定用于校验服务器证书和主机名的 CA 文件。数据库需事先建好，采集账号需要 `SELECT`、`INSERT`、`UPDATE` 权限，初始化表时还需 `CREATE` 权限。

## Tushare 基础数据采集

| 任务名 | MySQL 目标表 | 数据内容 |
| --- | --- | --- |
| `stock_basic` | `ts_basic_stock_list` | 沪深北股票名录，包含上市、退市和暂停上市状态 |
| `trade_cal` | `ts_basic_trade_cal` | 沪深交易所日历，包含开市和休市日期 |
| `daily` | `ts_quotation_daily` | 未复权股票日线 |
| `daily_basic` | `ts_quotation_daily_basic` | 每日估值、换手率、股本和市值等指标 |
| `adj_factor` | `ts_quotation_adj_factor` | 日线复权因子 |
| `stk_limit` | `ts_quotation_stk_limit` | 每日涨跌停价格 |
| `moneyflow` | `ts_quotation_moneyflow` | 个股每日资金流向 |
| `stock_st` | `ts_basic_stock_st` | 每日 ST 股票名单 |
| `suspend_d` | `ts_quotation_suspend_d` | 每日停复牌事件及日内停牌时段 |

`init` 建表并校验字段和唯一键，`sync` 采集并写入数据。两条命令都接受一个或多个任务名，多个任务用空格分隔，`all` 表示全部九项。

```bash
# 初始化全部表并采集一个月
aiq-tushare init all
aiq-tushare sync all --start 20250101 --end 20250131

# 初始化指定表，只同步一天的停复牌记录
aiq-tushare init suspend_d
aiq-tushare sync suspend_d --start 20250205

# 同步指定股票在区间内的日线和复权因子
aiq-tushare sync daily adj_factor --start 20250205 --end 20250207 --codes 000001.SZ 600000.SH

# 更新股票名录
aiq-tushare sync stock_basic
```

- 除 `stock_basic` 外，各任务都要求 `--start YYYYMMDD`。`--end` 默认为起始日，区间包含首尾两天。`stock_basic` 读取采集时的名录。
- `--codes` 接受空格分隔的股票代码。`trade_cal` 按交易所采集，包含它的命令（如 `sync all`）不能带 `--codes`。
- 每组查询参数的所有分页成功后才提交。重跑时重新请求接口，按唯一键插入或更新。对于 `stock_st`、`suspend_d`，本次响应中未出现的旧记录会保留。
- 默认每分钟最多请求 60 次，可用 `--requests-per-minute` 调整。

## iFind 指数日线采集

按月请求指定指数的行情和成分统计指标，保存为本地 CSV。`--start` 和 `--end` 使用 `YYYY-MM`，`--codes` 使用英文逗号分隔多个指数。[采集脚本](tools/ingest/fetch_ifind_index.py)

```bash
export IFIND_TOKEN='YOUR_IFIND_TOKEN'
python3 -m tools.ingest.fetch_ifind_index --start 2025-01 --end 2025-03 \
  --codes 000300.SH,000905.SH --token "$IFIND_TOKEN" --output ./ifind_index_daily.csv
```

脚本会跳过输出文件中已经出现的月份，即使该月只含部分日期或指数。补采这些月份时可指定新的输出文件。采集结束后，脚本按日期和指数代码去重、排序。

## MySQL 表与文件传输

这两个工具各自通过脚本中的 `DB_URI` 连接 MySQL。运行前请核对源库或目标库。

| 方向 | 输入与写入方式 |
| --- | --- |
| [表导出到文件](tools/sync/table_to_file.py) | 读取 `--table_name` 指定的整张表，写入 `--export_file` 指定的 CSV 或 XLSX |
| [iFind 文件导入表](tools/sync/file_to_table.py) | 读取含 iFind 原始字段的 CSV 或 Excel，映射列名后追加到 `ths_idx_index_daily`。重复导入同一指数同一天的记录时，有业务唯一键会报冲突，无唯一键则会写入重复行 |

```bash
python3 -m tools.sync.table_to_file --table_name ts_basic_stock_list --export_file ./stock_list.csv
python3 -m tools.sync.file_to_table --src_file ./ifind_index_daily.csv
```

## 从 MySQL 导出研究数据集

`--save_dir` 指定输出根目录。脚本使用前面配置的 MySQL 环境变量，也可用 `--host`、`--user`、`--passwd` 临时覆盖连接参数。股票和指数日线脚本的 `--freq` 仅支持 `daily`，可省略。

| 数据集 | 必需数据 | 相对于输出根目录的文件 |
| --- | --- | --- |
| [交易日历](tools/export/trading_calendar.py) | `ts_basic_trade_cal` 中的开市日期 | `calendars/trade_days.csv` |
| [股票日线](tools/export/stock_daily.py) | `ts_quotation_daily`、`ts_basic_stock_st`、`ts_quotation_suspend_d` | `features/daily/<股票代码>.csv` |
| [指数成分股](tools/export/index_universe.py) | 外部每日成分表 `ts_idx_index_cons` | `universes/<指数代码>.csv` |
| [指数日线](tools/export/index_daily.py) | iFind 指数表 `ths_idx_index_daily` | `features/index/daily/<指数代码>.csv` |

```bash
python3 -m tools.export.trading_calendar --save_dir ./data
python3 -m tools.export.stock_daily --save_dir ./data
python3 -m tools.export.index_universe --index_name 000906.SH --save_dir ./data
python3 -m tools.export.index_daily --save_dir ./data
```

### 股票日线字段

每只股票按交易日升序输出已有行情。后来退市、戴帽或缺少股票名录的证券也保留历史记录。

| 字段 | 取值规则 |
| --- | --- |
| `Is_st` | 假定导出区间的 ST 名单完整。股票代码和交易日同时命中名单记为 `1`，其余记为 `0` |
| `Is_suspend` | 同一股票当天存在 `suspend_type='S'` 且 `suspend_timing` 为空的记录时记为 `1`，其余记为 `0`。全天停牌且没有日线的日期不会生成行情行。[Tushare 停复牌字段](https://tushare.pro/document/2?doc_id=214) |
| `Mfd_inflow_vol_ratio` | 当日净流入量 `moneyflow.net_mf_vol` 除以成交量 `daily.vol`。成交量为零或缺少资金流数据时留空 |
| `Ind_class_l1`、`Ind_class_l2` | 按 `ts_idx_industry_cons` 的有效区间 `[in_date, out_date)` 匹配。空退出日表示持续有效，缺失、冲突或无法映射的分类留空 |
| `Mkt_class` | 取自股票名录快照的板块编码，无法映射时留空 |

每日指标、复权因子、涨跌停价和资金流按股票代码和交易日补充。缺少相应表或记录时，对应字段留空。

### 指数范围

`index_universe` 导出指定指数每天的全部成分，包含 ST 股票，按交易日和股票代码排序。`index_daily` 固定导出 `000300.SH`、`000903.SH`、`000905.SH`、`000906.SH`、`000852.SH`。

仓库另附历史指数成分加工草稿，使用写在脚本中的本地文件路径。它从当前成分出发正向应用历史调整，生成的结果可能含当时尚未纳入的股票。[历史成分加工草稿](tools/processing/process_index_constituents.py)

## 分钟行情处理

输入目录中每只股票一个 CSV，例如 `000001.SZ.csv`。文件需包含 `trade_time, open, close, high, low, vol, amount`。脚本从文件名提取股票代码，保留输入频率和原始价格，无需连接 MySQL 或读取复权因子。[分钟行情脚本](tools/processing/process_stock_intraday_features.py)

```bash
python3 -m tools.processing.process_stock_intraday_features \
  --src_minute_dir ./raw/5min --dst_dir ./data/features/5min
```

输出目录中保留原文件名，列顺序为 `Instrument, Trade_time, Open, Close, High, Low, Volume, AMount`。

## 数据质量检查

用一条命令检查股票日线，报告同时列出缺失交易日和字段缺失率。`--data_dir` 指向导出数据集的根目录，起止日期均包含在校验区间内。省略日期时使用交易日历的首尾日期。如果日历含未来开市日，可用 `--end_date` 指定本批日线的截止日。[日线质量检查脚本](tools/validation/check_stock_missing_data.py)

```bash
python3 -m tools.validation.check_stock_missing_data --data_dir ./data \
  --start_date 2025-02-05 --end_date 2025-02-28
```

| 默认输入路径（相对于 `--data_dir`） | 用途 | 自定义路径 |
| --- | --- | --- |
| `calendars/trade_days.csv` | 交易日历，使用 `Exchange` 和 `Date` 读取 SSE 开市日 | `--calendar_file` |
| `features/daily/<股票代码>.csv` | 股票日线，按 `Date` 选取实际行情行 | `--feature_dir` |
| `stock_list.csv`（可选） | 股票名录，使用 `ts_code, list_date, delist_date` 确定上市区间并识别整只股票缺文件 | `--stock_list_file` |
| `suspend/suspend.csv`（可选） | 停复牌事件，使用 `ts_code, trade_date, suspend_type, suspend_timing` 识别全天停牌 | `--suspend_file` |

**交易日缺失率**按缺少的行情日数除以应有行情日数计算。应有日期取校验区间和上市区间内的开市日，再扣除全天停牌日。上市日计入，退市生效日起排除。只有类型为 `S` 且停牌时段为空的事件视为全天停牌。缺少名录时，只检查已有文件，上市日取可用的 `List_date`，未知边界按校验区间处理。缺少停牌文件时，报告中的行情缺口仍需核实是否为全天停牌。

**字段缺失率**按每个字段在校验区间内的空值数除以实际行情行数计算。脚本自动检查日线导出表头及输入文件中的扩展列，并列出缺列的文件。文件少一列时，该文件在区间内的每一行都计为该列缺失。整天或整只股票缺失只影响交易日统计。

命令会报告文件读取情况。成功完成统计时返回 `0`，发现的缺日和缺列均列入报告。输入无效或部分文件读取失败时返回非零状态。区间内没有实际行情行时，脚本报告可判定的交易日缺口，字段缺失率显示为 `N/A`，并返回非零状态。
