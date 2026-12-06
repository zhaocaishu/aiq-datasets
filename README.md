# AIQ-Datasets

A 股量化选股数据工具集。股票基础数据由 Tushare 同步到 MySQL，iFinD 指数日线先采集为 CSV，再导入 MySQL。研究数据集从 MySQL 导出，分钟行情处理和数据质量检查直接读取本地 CSV。以下命令均在项目根目录运行。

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

默认连接端口为 `3306`，数据库为 `stock_info`。可通过 `AIQ_MYSQL_PORT`、`AIQ_MYSQL_DATABASE` 覆盖默认值，通过 `AIQ_MYSQL_SSL_CA` 指定用于校验服务器证书和主机名的 CA 文件。数据库需事先建好。采集账号需要 `SELECT`、`INSERT`、`UPDATE` 权限，初始化表时还需 `CREATE` 权限。`aiq-tushare list` 可直接运行，`init` 只需 MySQL 配置，`sync` 还需 `TUSHARE_TOKEN`。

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

`init` 创建缺少的表，并检查存储引擎、采集字段和唯一键。已有表结构不符时会报错。`sync` 校验目标表后采集并写入数据。两条命令都接受一个或多个任务名，多个任务用空格分隔，单独使用 `all` 表示全部九项。

```bash
# 初始化全部表，更新股票名录并采集其余任务 1 月的数据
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

- `stock_basic` 无需起止日期。它按上市（`L`）、退市（`D`）、暂停上市（`P`）三种状态查询采集时的名录，并按 `ts_code` 更新。与其他任务一起同步时，名录仍是采集当时的快照。
- 其他任务都要求 `--start YYYYMMDD`。`--end` 默认为起始日，区间包含首尾两天。
- `--codes` 接受空格分隔的股票代码。`trade_cal` 按交易所采集，包含它的命令（如 `sync all`）不能带 `--codes`。
- 重跑时重新请求接口，按业务唯一键插入或更新。每组查询参数的所有分页成功后提交一次，本次响应中未出现的旧记录会保留。
- 默认每分钟最多请求 60 次，可用 `--requests-per-minute` 调整。

## iFinD 指数日线采集

按月请求指定指数的行情和成分统计指标，保存为本地 CSV。`--start` 和 `--end` 使用 `YYYY-MM`，`--codes` 使用英文逗号分隔多个指数。[采集脚本](tools/ingest/fetch_ifind_index.py)

```bash
export IFIND_TOKEN='YOUR_IFIND_TOKEN'
python3 -m tools.ingest.fetch_ifind_index --start 2025-01 --end 2025-03 \
  --codes 000300.SH,000903.SH,000905.SH,000906.SH,000852.SH \
  --token "$IFIND_TOKEN" --output ./ifind_index_daily.csv
```

脚本会跳过输出文件中已经出现的月份，即使该月只含部分日期或指数。接口请求失败或返回空数据时，脚本会继续处理后续月份。采集结束后按日期和指数代码去重、排序。导入 MySQL 前可核对日志和 CSV 的月份、指数覆盖情况，补采不完整的月份时指定新的输出文件。

## MySQL 表与文件传输

这两个工具各自使用脚本中的 `DB_URI`。运行前将其设为实际的源库或目标库。导出文件的父目录需已存在。

| 方向 | 输入与写入方式 |
| --- | --- |
| [表导出到文件](tools/sync/table_to_file.py) | 读取 `--table_name` 指定的整张表。`--export_file` 支持 `.csv` 和 `.xlsx`，省略后缀时自动补 `.csv` |
| [iFinD 文件导入表](tools/sync/file_to_table.py) | 读取含 iFinD 原始字段的 CSV 或 Excel，映射列名后追加到 `ths_idx_index_daily`。重复导入同一指数同一天的记录时，有业务唯一键会报冲突，无唯一键则会写入重复行 |

```bash
# 导出到交易日缺失检查默认读取的位置
mkdir -p ./data/reference
python3 -m tools.sync.table_to_file --table_name ts_basic_stock_list --export_file ./data/reference/stock_list.csv
python3 -m tools.sync.table_to_file --table_name ts_quotation_suspend_d --export_file ./data/reference/suspend_d.csv

# 将采集的 iFinD 指数日线追加到 MySQL
python3 -m tools.sync.file_to_table --src_file ./ifind_index_daily.csv
```

## 从 MySQL 导出研究数据集

`--save_dir` 指定输出根目录。脚本使用前面配置的 MySQL 环境变量，也可用 `--host`、`--user`、`--passwd` 临时覆盖连接参数。股票和指数日线脚本的 `--freq` 仅支持 `daily`，可省略。

| 数据集 | 必需数据 | 相对于输出根目录的文件 |
| --- | --- | --- |
| [交易日历](tools/export/trading_calendar.py) | `ts_basic_trade_cal` 中的开市日期 | `calendars/trade_days.csv` |
| [股票日线](tools/export/stock_daily.py) | `ts_quotation_daily`、`ts_basic_stock_list`、`ts_basic_stock_st`、`ts_quotation_suspend_d` | `features/daily/<股票代码>.csv` |
| [指数成分股](tools/export/index_universe.py) | 外部每日成分表 `ts_idx_index_cons` | `universes/<指数代码>.csv` |
| [指数日线](tools/export/index_daily.py) | iFinD 指数表 `ths_idx_index_daily` | `features/index/daily/<指数代码>.csv` |

```bash
python3 -m tools.export.trading_calendar --save_dir ./data
python3 -m tools.export.stock_daily --save_dir ./data
python3 -m tools.export.index_universe --index_name 000906.SH --save_dir ./data
python3 -m tools.export.index_daily --save_dir ./data
```

### 股票日线字段

按 `ts_quotation_daily` 中出现过的股票代码导出，每只股票的已有行情按交易日升序排列。后来退市、戴帽或在名录中找不到匹配记录的股票，都保留其历史行情。

| 字段 | 取值规则 |
| --- | --- |
| `Is_st` | 假定导出区间的 ST 名单完整。股票代码和交易日同时命中名单记为 `1`，其余记为 `0` |
| `Is_suspend` | 同一股票当天存在 `suspend_type='S'` 且 `suspend_timing` 为空的记录时记为 `1`，其余记为 `0`。全天停牌且没有日线的日期不会生成行情行。[Tushare 停复牌字段](https://tushare.pro/document/2?doc_id=214) |
| `Mfd_inflow_vol_ratio` | 当日净流入量 `moneyflow.net_mf_vol` 除以成交量 `daily.vol`。成交量为零或缺少资金流数据时留空 |
| `Ind_class_l1`、`Ind_class_l2` | 按外部可选表 `ts_idx_industry_cons` 的有效区间 `[in_date, out_date)` 匹配。空退出日表示持续有效，缺表、缺记录、冲突或无法映射的分类留空 |
| `Mkt_class` | 取自股票名录快照的板块编码，无法映射时留空 |
| `List_date` | 来自股票名录的上市日期。缺少名录记录或上市日期时，导出仍保留行情行并将该列留空，交易日缺失检查会报告该文件的上市日期错误 |

每日指标、复权因子、涨跌停价和资金流按股票代码和交易日补充。缺少相应表或记录时，对应字段留空。

### 指数范围

`index_universe` 导出指定指数每天的全部成分，包含 ST 股票，按交易日和股票代码排序。

`index_daily` 固定导出 `000300.SH`、`000903.SH`、`000905.SH`、`000906.SH`、`000852.SH`。该脚本按数据库返回的列顺序写入固定 CSV 表头，已有表的列顺序须与脚本表头对应。查询没有指定行顺序，按时间计算指标前应先按日期排序。

仓库另附历史指数成分加工草稿，使用写在脚本中的本地文件路径。它从当前成分出发正向应用历史调整，生成的结果可能含当时尚未纳入的股票。[历史成分加工草稿](tools/processing/process_index_constituents.py)

## 分钟行情处理

输入目录中每只股票一个 CSV，例如 `000001.SZ.csv`。文件需包含 `trade_time, open, close, high, low, vol, amount`。脚本从文件名提取股票代码，保留输入频率和原始价格，无需连接 MySQL 或读取复权因子。[分钟行情脚本](tools/processing/process_stock_intraday_features.py)

```bash
python3 -m tools.processing.process_stock_intraday_features \
  --src_minute_dir ./raw/5min --dst_dir ./data/features/5min
```

输出目录中保留原文件名，列顺序为 `Instrument, Trade_time, Open, Close, High, Low, Volume, AMount`。

## 数据质量检查

交易日缺失检查找出每只股票应有行情却缺少记录的日期。字段缺失率检查统计已有 CSV 行中各列的缺失情况。完整检查股票日线时，分别运行这两个脚本。

### 检查缺失交易日

`--data_dir` 指向导出数据集的根目录。默认检查交易日历覆盖的全部日期，按缺失率从高到低列出前 10 只股票，每只最多展示前 10 个缺失日期。`--topk` 调整展示的股票数量。`--start_date` 和 `--end_date` 限定区间，包含首尾两天。只查一天时，将起止日期设为同一天。如果日历含未来开市日，用 `--end_date` 指定本批行情的截止日。[缺失交易日脚本](tools/validation/check_stock_missing_data.py)

```bash
# 使用默认路径和日历区间
python3 -m tools.validation.check_stock_missing_data --data_dir ./data

# 检查指定区间，显示缺失率最高的 20 只股票
python3 -m tools.validation.check_stock_missing_data --data_dir ./data \
  --start_date 2008-01-01 --end_date 2025-12-31 --topk 20
```

| 默认输入路径（相对于 `--data_dir`） | 用途 | 自定义路径 |
| --- | --- | --- |
| `calendars/trade_days.csv` | 交易日历，使用 `Exchange` 和 `Date` 读取 SSE 开市日 | `--calendar_file` |
| `features/daily/<股票代码>.csv` | 股票日线，读取 `Date` 和可用的 `List_date` | `--feature_dir` |
| `reference/stock_list.csv`（可选） | 股票名录，使用 `ts_code, list_date, delist_date` 确定上市区间并识别整只股票缺文件 | `--stock_list_file` |
| `reference/suspend_d.csv`（可选） | 停复牌事件，使用 `ts_code, trade_date, suspend_type, suspend_timing` 识别全天停牌 | `--suspend_file` |

交易日缺失率等于缺少的行情日数除以应有行情日数。应有日期取校验区间和上市区间内的开市日，上市日计入，退市生效日起排除，再扣除全天停牌日（`suspend_type='S'` 且 `suspend_timing` 为空）。

- **参考文件**。默认位置缺少名录时，只检查已有行情文件。没有股票名录记录时，上市日取日线的 `List_date`，缺少该列时从校验起始日算起。默认位置缺少停复牌文件时，缺口统计可能包含全天停牌日。显式指定参考文件时，路径必须存在。
- **日期字段**。股票名录的 `list_date` 每行必填。日线中只要有 `List_date` 列，每行都要填写该股票的同一上市日期，即使名录已提供上市日期。日历和日线的 `Date`、停复牌记录的 `trade_date` 同样必填。有效日期格式为 `YYYYMMDD` 或 `YYYY-MM-DD`。日期值无效时会报告文件和列名。退市日期 `delist_date` 和停牌时段 `suspend_timing` 可填空白、`NULL` 或 `\N`。

### 统计字段缺失率

`--input_dir` 指向存放 CSV 的目录，只统计该目录直属文件中的全部数据行。省略 `--schema` 时，统计输入中出现过的所有列。指定 `daily` 或 `minute` 会额外检查对应的标准表头，因此也能发现整批文件共同缺少的标准列。[字段缺失率脚本](tools/validation/check_stock_nan_percentage.py)

```bash
# 股票日线
python3 -m tools.validation.check_stock_nan_percentage --input_dir ./data/features/daily --schema daily

# 标准分钟行情
python3 -m tools.validation.check_stock_nan_percentage --input_dir ./data/features/5min --schema minute

# 其他 CSV（以指数日线为例），按输入中出现过的列统计
python3 -m tools.validation.check_stock_nan_percentage --input_dir ./data/features/index/daily
```

字段缺失率等于该列的缺失行数除以成功读取的总行数。空值按 pandas 读取 CSV 的默认规则识别，例如空字段、`NaN`、`NULL` 计为缺失，纯空格和字面值 `\N` 会作为普通文本读取。文件缺少整列时，该文件的全部行都计为该列缺失。例如两个文件各有一行，只有一个文件含有效的 `Close`，则 `Close` 缺失率为 50%。

两个检查脚本都在终端输出报告。发现缺日、缺列或空值时，统计成功仍返回 `0`。输入无效、文件读取失败或无法完成统计时返回非零退出码。
