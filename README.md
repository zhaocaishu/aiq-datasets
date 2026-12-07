# AIQ-Datasets

A 股量化选股数据工具集，支持基础数据采集、行情数据集导出和数据质量检查。命令示例均在项目根目录执行，以 `./data` 为数据集根目录。

| 功能 | 数据来源 | 输出 |
| --- | --- | --- |
| [股票日线与交易日历](#股票日线与交易日历) | 同步至 MySQL 的 Tushare 基础数据 | 按股票代码分文件的日线行情、仅含开市日的交易日历 |
| [指数日线与成分股](#指数日线与成分股) | iFinD 指数行情、MySQL 每日指数成分表 | 按指数代码分文件的日线行情和每日成分股名单 |
| [分钟行情处理](#分钟行情处理) | 按股票代码分文件的原始分钟行情 | 保留原始采样频率、字段名称统一的 CSV 文件 |
| [数据质量检查](#数据质量检查) | 本地行情 CSV、交易日历及参考文件 | 按股票统计的缺失交易日、按字段统计的缺失行数和缺失率 |

[基础数据表说明](docs/基本数据.md) · [量化选股数据资产设计](docs/数据设计.md)

## 安装与配置

安装项目及其依赖后，可通过 `aiq-tushare list` 查看采集任务、对应的 MySQL 表，以及各任务是否需要日期参数。

```bash
pip3 install -e .
aiq-tushare list
```

Tushare 采集命令通过环境变量读取 MySQL 连接参数和 Tushare API 令牌。

```bash
export AIQ_MYSQL_HOST='127.0.0.1'
export AIQ_MYSQL_USER='YOUR_USER'
export AIQ_MYSQL_PASSWORD='YOUR_PASSWORD'
export TUSHARE_TOKEN='YOUR_TUSHARE_TOKEN'
```

在 Bash 登录环境中，可将上述配置写入 `~/.bash_profile`。执行 `source ~/.bash_profile` 即可在当前会话加载配置。

MySQL 默认端口为 `3306`，默认数据库为 `stock_info`，可分别通过 `AIQ_MYSQL_PORT` 和 `AIQ_MYSQL_DATABASE` 指定。设置 `AIQ_MYSQL_SSL_CA` 后，客户端使用指定的 CA 文件验证服务器证书，并校验主机名。

| 命令或工具 | 连接配置 |
| --- | --- |
| `aiq-tushare list` | 读取本地任务定义，无需数据库连接或 API 令牌 |
| `aiq-tushare init`、`aiq-tushare sync` | 均使用 MySQL 环境变量。`sync` 还需 `TUSHARE_TOKEN`。数据库须预先创建。建表需要 `CREATE` 权限，同步数据需要 `SELECT`、`INSERT`、`UPDATE` 权限 |
| `tools.export.*` | 使用 MySQL 环境变量。命令行参数 `--host`、`--user` 和 `--passwd` 可分别覆盖主机、用户名和密码 |
| `tools.sync.*` | 两个传输脚本分别通过各自的 `DB_URI` 连接 MySQL。导出时核对源数据库，导入时核对目标数据库。[表导出到文件](tools/sync/table_to_file.py) · [iFinD 文件导入表](tools/sync/file_to_table.py) |

## 股票日线与交易日历

### 同步 Tushare 基础表

首次同步前，执行 `init` 创建缺少的目标表，并校验存储引擎、字段及唯一键。随后执行 `sync` 采集并写入数据。两个子命令均接受一个或多个任务名称，多个名称以空格分隔。单独指定 `all` 表示全部九项任务。

```bash
# 初始化全部目标表，更新股票名录，采集其余八项任务在 2025 年 1 月的数据
aiq-tushare init all
aiq-tushare sync all --start 20250101 --end 20250131

# 同步股票名录
aiq-tushare sync stock_basic

# 初始化停复牌表，并同步指定日期的记录
aiq-tushare init suspend_d
aiq-tushare sync suspend_d --start 20250205

# 同步指定股票在指定日期区间内的日线行情和复权因子
aiq-tushare sync daily adj_factor --start 20250205 --end 20250207 \
  --codes 000001.SZ 600000.SH
```

| 任务 | MySQL 目标表 | 数据内容 |
| --- | --- | --- |
| `stock_basic` | `ts_basic_stock_list` | 上交所、深交所、北交所股票名录 |
| `trade_cal` | `ts_basic_trade_cal` | 上交所和深交所的开市日、休市日 |
| `daily` | `ts_quotation_daily` | 未复权股票日线 |
| `daily_basic` | `ts_quotation_daily_basic` | 估值、换手率、股本和市值 |
| `adj_factor` | `ts_quotation_adj_factor` | 日线复权因子 |
| `stk_limit` | `ts_quotation_stk_limit` | 每日涨停价和跌停价 |
| `moneyflow` | `ts_quotation_moneyflow` | 个股每日资金流向 |
| `stock_st` | `ts_basic_stock_st` | 每日 ST 股票名单 |
| `suspend_d` | `ts_quotation_suspend_d` | 停复牌事件和日内停牌时段 |

- `stock_basic` 按 `ts_code` 更新采集时点的股票名录，无需指定日期。采集范围包括上市（`L`）、退市（`D`）和暂停上市（`P`）三种状态。
- 其余任务均需指定 `--start YYYYMMDD`。省略 `--end` 时仅同步起始日，指定 `--end` 时同步区间包含起止日期。
- `--codes` 用于指定股票代码，多个代码以空格分隔。`trade_cal` 按交易所采集。凡包含该任务的命令（含 `sync all`）均不接受 `--codes`。
- 再次执行 `sync` 时，程序重新请求接口。对每组查询参数，全部分页处理成功后提交事务。写入时按业务唯一键新增或更新记录，接口本次未返回的记录继续保留。默认请求上限为每分钟 60 次，可通过 `--requests-per-minute` 调整。

### 导出股票日线与交易日历

```bash
python3 -m tools.export.trading_calendar --save_dir ./data
python3 -m tools.export.stock_daily --save_dir ./data
```

| 输出文件（相对于 `--save_dir`） | 数据来源与导出范围 |
| --- | --- |
| `calendars/trade_days.csv` | 从 `ts_basic_trade_cal` 提取开市记录，输出交易所代码 `Exchange` 和交易日期 `Date`。[交易日历脚本](tools/export/trading_calendar.py) |
| `features/stock/daily/<股票代码>.csv` | 导出股票名录与日线表中均有记录的沪深股票。证券代码发生变更时，新旧代码分别匹配。保留退市、暂停上市及 ST 股票已有的历史行情。[股票日线脚本](tools/export/stock_daily.py) |

`stock_daily` 依赖 `ts_basic_stock_list`、`ts_quotation_daily`、`ts_basic_stock_st` 和 `ts_quotation_suspend_d` 四张表。日线及辅助表按股票代码和源表中的交易日期关联，每只股票的记录按交易日期排序。Tushare 入库日期格式为 `YYYYMMDD`，CSV 中的日期格式为 `YYYY-MM-DD`。

每只股票的日线文件写入成功后替换同名文件。本次导出范围以外的文件仍保留在输出目录中。股票和指数日线导出命令的 `--freq` 仅支持 `daily`，可省略。

| 关键字段 | 取值规则 |
| --- | --- |
| `Is_st` | ST 标志。以历史 ST 名单完整为前提，股票代码列入该交易日的 ST 名单时取 `1`，其余取 `0` |
| `Is_suspend` | 全天停牌标志。该股票在该交易日存在 `suspend_type='S'` 且 `suspend_timing` 为空的记录时取 `1`，其余取 `0`。仅在已有日线记录中标注。[停复牌字段说明](https://tushare.pro/document/2?doc_id=214) |
| `Mfd_inflow_vol_ratio` | 当日资金净流入量占成交量的比例，计算公式为 `moneyflow.net_mf_vol / NULLIF(daily.vol, 0)`。分子、分母的单位均为手，分母为零或任一输入缺失时留空 |
| `Mfd_large_amount_ratio` | 分别汇总大单和特大单的买入金额与卖出金额，按 `(买入金额 − 卖出金额) / (买入金额 + 卖出金额)` 计算。分母为零或任一输入缺失时留空 |
| `Mkt_class` | 按名录快照的板块名称编码。科创板、创业板为 `0`，主板、中小板为 `1`，其他值留空 |
| `Ind_class_l1`、`Ind_class_l2` | 一级、二级行业编码。按交易日匹配可选行业表 `ts_idx_industry_cons` 的有效区间 `[in_date, out_date)`。退出日期为空表示持续有效，缺失、存在冲突或无法映射的分类留空 |
| `List_date` | 股票名录中的上市日期。源字段为空时，导出的 CSV 字段为空，交易日覆盖检查将其视为无效日期 |

每日指标、复权因子、涨跌停价及资金流向均为补充字段。缺少对应的辅助表或当日记录时，导出程序保留日线记录，并将相关字段留空。

### 导出股票名录与停复牌记录

`table_to_file` 将 `--table_name` 指定的表全量导出到 `--export_file`。输出格式由扩展名决定，支持 `.csv` 和 `.xlsx`。省略扩展名时自动添加 `.csv`。以下命令将股票名录和停复牌记录导出到交易日覆盖检查默认使用的 `reference/` 目录。

```bash
mkdir -p ./data/reference
python3 -m tools.sync.table_to_file --table_name ts_basic_stock_list \
  --export_file ./data/reference/stock_list.csv
python3 -m tools.sync.table_to_file --table_name ts_quotation_suspend_d \
  --export_file ./data/reference/suspend_d.csv
```

## 指数日线与成分股

### 指数日线采集、入库与导出

```bash
# 按月采集 iFinD 指数行情及成分股统计指标
export IFIND_TOKEN='YOUR_IFIND_TOKEN'
python3 -m tools.ingest.fetch_ifind_index --start 2025-01 --end 2025-03 \
  --codes 000300.SH,000903.SH,000905.SH,000906.SH,000852.SH \
  --token "$IFIND_TOKEN" --output ./ifind_index_daily.csv

# 将原始指标映射为表字段，追加到 ths_idx_index_daily
python3 -m tools.sync.file_to_table --src_file ./ifind_index_daily.csv

# 从 MySQL 导出到 ./data/features/index/daily/<指数代码>.csv
python3 -m tools.export.index_daily --save_dir ./data
```

采集区间按月指定，`--start` 和 `--end` 的格式为 `YYYY-MM`。`--codes` 中的多个指数代码以英文逗号分隔。采集程序按输出文件中已出现的月份跳过请求，即使该月仅包含部分指数或交易日。补采这类月份时应指定新的输出文件。单月请求失败或无有效数据时，程序继续处理后续月份。采集结束后，按日期和指数代码去重并排序。[iFinD 采集脚本](tools/ingest/fetch_ifind_index.py)

入库程序将含 iFinD 原始字段的 CSV 或 Excel 文件追加到 `ths_idx_index_daily`。重复导入同一指数、同一交易日的记录时，若目标表以指数代码和交易日期建立了唯一键，写入将因唯一键冲突而失败。缺少该约束时，表中可能出现重复记录。

导出程序固定处理示例中的五个指数，按数据库返回的列顺序写入固定 CSV 表头。源表列顺序须与表头一致。导出的记录顺序由数据库返回结果决定，计算时间序列指标前应按交易日期排序。[指数日线脚本](tools/export/index_daily.py)

### 导出每日指数成分股

```bash
python3 -m tools.export.index_universe --index_name 000906.SH --save_dir ./data
```

此命令依赖外部每日指数成分表 `ts_idx_index_cons`。导出范围为指定指数各交易日的全部成分股，包含 ST 股票。输出文件为 `universes/<指数代码>.csv`，记录按交易日期、股票代码升序排列。[指数成分股脚本](tools/export/index_universe.py)

仓库另附历史成分股处理示例，输入文件路径固定在脚本中。该示例从当前成分股名单出发，按时间正序应用历史调整，可能将股票提前计入其实际纳入日期之前的成分股名单。[历史成分股处理示例](tools/processing/process_index_constituents.py)

## 分钟行情处理

原始股票 5 分钟行情按股票代码分文件存储，例如 `./raw_data/stock/5min/000001.SZ.csv`。以下命令将标准化结果写入 `./data/features/stock/5min/`，保留原文件名、价格和采样频率，统一字段名称和交易时间格式。处理仅依赖本地 CSV，无需 MySQL 连接或复权因子。可通过 `--src_minute_dir` 和 `--dst_dir` 分别指定其他输入、输出目录。[分钟行情脚本](tools/processing/process_stock_intraday_features.py)

```bash
python3 -m tools.processing.process_stock_intraday_features
```

| 输入文件必需字段 | 输出文件字段顺序（文件名与输入一致） |
| --- | --- |
| `trade_time, open, close, high, low, vol, amount` | `Instrument, Trade_time, Open, Close, High, Low, Volume, AMount` |

## 数据质量检查

| 检查项目 | 统计范围 | 报告内容 |
| --- | --- | --- |
| 交易日覆盖检查 | `--feature_dir` 下已有的股票日线 CSV，默认目录为 `--data_dir` 下的 `features/stock/daily/` | 各股票在检查区间内缺少日线记录的交易日期、数量及缺失率 |
| 字段缺失率统计 | `--input_dir` 指定同类 CSV 文件所在目录。统计该目录下的所有 CSV 文件，包括历次导出保留的文件，仅限当前目录层级 | 各字段的缺失行数和缺失率，包括文件缺少整列的情形 |

两项检查均在终端输出报告。退出码反映检查的执行状态。统计完成时返回 `0`，报告中的缺失率可以大于零。输入无效、文件读取失败或无法完成统计时返回非零退出码。

### 交易日覆盖检查

```bash
# 按交易日历覆盖区间和默认参考文件路径检查
python3 -m tools.validation.check_stock_missing_data --data_dir ./data

# 检查指定日期区间，最多列出 20 只存在缺口的股票
python3 -m tools.validation.check_stock_missing_data --data_dir ./data \
  --start_date 2008-01-01 --end_date 2025-12-31 --topk 20
```

| 默认路径（相对于 `--data_dir`） | 输入字段 | 路径参数 |
| --- | --- | --- |
| `calendars/trade_days.csv` | `Exchange`、`Date`。使用上交所（`SSE`）开市日 | `--calendar_file` |
| `features/stock/daily/<股票代码>.csv` | `Date` 为必需列，`List_date` 为可选列 | `--feature_dir` |
| `reference/stock_list.csv`（可选） | `ts_code, delist_date`。可选列 `list_status` 用于识别已退市但缺少摘牌日期的股票 | `--stock_list_file` |
| `reference/suspend_d.csv`（可选） | `ts_code, trade_date, suspend_type, suspend_timing` | `--suspend_file` |

参检股票由日线目录中已有的 CSV 文件确定。脚本从文件名取得股票代码，在股票名录中匹配摘牌生效日 `delist_date`。日线文件含 `List_date` 时，从上市日期与检查起始日期中较晚的一天开始检查。缺少该列时，从检查起始日期开始。

有摘牌日期的股票仅检查区间内早于摘牌生效日的开市日，其余股票检查至指定截止日。若名录标记股票已退市（`list_status=D`）但缺少摘牌日期，或日线文件中存在摘牌生效日及以后的行情，脚本报告该股票文件错误。

每只股票的**交易日缺失率**等于缺少日线记录的应有交易日数除以应有交易日总数。应有交易日取该股票检查区间内的上交所开市日，再扣除停复牌记录标明的全天停牌日。应有交易日数为零时，该股票的缺失率记为零。

默认路径下缺少股票名录或停复牌文件时，脚本会提示并继续检查，退市后的开市日或全天停牌日可能计为缺失。显式指定的 `--stock_list_file` 和 `--suspend_file` 必须存在。

默认检查区间为交易日历覆盖的全部日期。`--start_date` 和 `--end_date` 均包含当天，两者相同表示仅检查该日。若日历包含未来开市日，可将 `--end_date` 设为本批次行情的截止日期。

报告先列出日线文件总数、处理成功数和失败数。每个成功处理的文件对应一只股票。只要检查区间内有一个开市日落在该股上市有效期内，该股票就计入参检数。其余股票按未参检原因列出数量。

有缺失的股票占比等于至少缺一天日线的股票数除以参检股票数。日线记录缺失率等于所有参检股票的缺失记录总数除以应有记录总数，每只股票每个应有交易日计一条。

明细表按交易日缺失率降序列出存在缺口的股票，显示缺失天数、应有天数、缺失率和首个缺失日。默认最多列出 10 只，可通过 `--topk` 调整。添加 `--show_dates` 可查看表中每只股票最早的 10 个缺失日期。[交易日覆盖检查脚本](tools/validation/check_stock_missing_data.py)

输入日期支持 `YYYYMMDD` 和 `YYYY-MM-DD` 两种格式。交易日历及日线文件中的 `Date`、停复牌记录中的 `trade_date` 均为必填字段。日线文件包含 `List_date` 列时，每条记录均须提供有效值，且同一文件内的上市日期须一致。日期格式无效时，错误信息包含文件路径和列名。停牌时段 `suspend_timing` 允许使用空白、`NULL` 或 `\N` 表示缺失。

### 字段缺失率统计

```bash
# 股票日线，检查标准日线表头及实际出现的扩展列
python3 -m tools.validation.check_stock_nan_percentage --input_dir ./data/features/stock/daily --schema daily

# 标准分钟行情
python3 -m tools.validation.check_stock_nan_percentage --input_dir ./data/features/stock/5min --schema minute

# 通用 CSV 按输入文件的字段并集统计，此处以指数日线为例
python3 -m tools.validation.check_stock_nan_percentage --input_dir ./data/features/index/daily
```

省略 `--schema` 时，统计范围为输入文件的字段并集。指定 `daily` 或 `minute` 时，统计范围同时包含对应的标准字段和输入文件中的扩展字段。即使所有文件均缺少某个标准字段，报告仍会列出该字段。[字段缺失率统计脚本](tools/validation/check_stock_nan_percentage.py)

**字段缺失率**等于该字段的缺失行数除以成功读取的数据总行数，以百分比表示。若某个文件缺少该字段，该文件的全部数据行均计入该字段的缺失行数。例如，两个文件各含一条记录，其中仅一条记录含有效的 `Close` 值，则 `Close` 的缺失率为 50%。

字段值按 pandas 默认 CSV 解析规则识别。空字段、`NaN` 和 `NULL` 计为缺失，仅含空格的字符串及字面值 `\N` 按普通文本处理。
