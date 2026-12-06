# AIQ-Datasets

A 股量化选股的数据准备工具。`aiq-tushare` 将股票基础信息、行情和交易状态同步到 MySQL。下表列出配套工具，请在项目根目录用 `python3 -m` 运行。表结构与脚本依赖见[基本数据](docs/基本数据.md)，整体资产规划见[数据设计](docs/数据设计.md)。

| 工具目录 | 用途 |
| --- | --- |
| [ingest](tools/ingest/) | 从 iFind 抓取指数日线并保存到本地 CSV |
| [sync](tools/sync/) | 在 MySQL 表与本地 CSV、Excel 文件之间传输数据 |
| [export](tools/export/) | 从 MySQL 生成交易日历、股票与指数日线、指数股票池等数据集 |
| [processing](tools/processing/) | 加工本地分钟行情和历史指数成分文件 |
| [validation](tools/validation/) | 检查 CSV 的字段缺失率和缺失交易日 |

## 安装与连接

在项目根目录执行以下命令即可安装项目及全部 Python 依赖。`aiq-tushare list` 可在配置凭据前运行，查看各任务的接口名、目标表和日期要求。

```bash
pip3 install -e .
aiq-tushare list
```

准备一个已有的 MySQL 数据库，以及拥有所需接口权限的 Tushare Pro Token。数据库账号同步数据需要 `SELECT`、`INSERT`、`UPDATE` 权限，建表还需 `CREATE` 权限。

将下面四行加入服务器账号的 `~/.bash_profile`，把示例值换成实际的数据库地址、用户名、密码和 Tushare Token。

```bash
export AIQ_MYSQL_HOST='127.0.0.1'
export AIQ_MYSQL_USER='YOUR_USER'
export AIQ_MYSQL_PASSWORD='YOUR_PASSWORD'
export TUSHARE_TOKEN='YOUR_TUSHARE_TOKEN'
```

保存后执行一次 `source ~/.bash_profile`，以后每次登录 Bash 时会自动加载。

默认端口为 `3306`，库名为 `stock_info`。需要自定义时可添加 `export AIQ_MYSQL_PORT=3307` 或 `export AIQ_MYSQL_DATABASE='YOUR_DATABASE'`。需要校验服务器证书和主机名时，可添加 `export AIQ_MYSQL_SSL_CA='/path/to/ca.pem'`。

## 采集 Tushare 数据

| 数据 | 任务名 | 采集范围 |
| --- | --- | --- |
| 股票列表 | `stock_basic` | 采集时的沪深北股票名录，包含上市、退市和暂停上市状态 |
| 交易日历 | `trade_cal` | 指定日期区间内沪深交易所的开市和休市日期 |
| 行情与资金流 | `daily`、`daily_basic`、`adj_factor`、`stk_limit`、`moneyflow` | 按交易日期采集未复权日线、每日指标、复权因子、涨跌停价和资金流向 |
| 交易状态 | `stock_st`、`suspend_d` | 按交易日期采集 ST 名单及停复牌记录 |

**首次建表与历史采集。** `init all` 在已有数据库中创建这 9 张表，并检查同名表的结构。`sync all` 采集全部任务。`--start` 和 `--end` 使用 `YYYYMMDD`，包含首尾两天。日期区间适用于日历、行情和交易状态，`stock_basic` 始终读取采集时的名录。

```bash
aiq-tushare init all
aiq-tushare sync all --start 20250101 --end 20250131
```

### 只同步指定的一张或多张表

在 `sync` 后填写任务名，多个任务名用空格分隔，按输入顺序同步。运行 `aiq-tushare list` 可查看任务与 MySQL 表名的对应关系，例如 `ts_quotation_suspend_d` 对应 `suspend_d`。首次建表也可以指定范围，如 `aiq-tushare init suspend_d` 或 `aiq-tushare init daily daily_basic adj_factor`。

```bash
# 单表：只同步指定日期的停复牌记录
aiq-tushare sync suspend_d --start 20250205

# 多表：同步同一区间的日线、每日指标和复权因子
aiq-tushare sync daily daily_basic adj_factor --start 20250101 --end 20250131

# 股票名录单独同步时无需日期
aiq-tushare sync stock_basic
```

### 日常更新与定向补数

省略 `--end` 即更新一天。`--codes` 用于进一步限定股票代码。交易日历按交易所查询，使用 `--codes` 时应单独列出股票任务。

```bash
# 更新一天的全部基础数据
aiq-tushare sync all --start 20250205

# 只补采一只股票在指定区间的日线和复权因子
aiq-tushare sync daily adj_factor --codes 000001.SZ --start 20250101 --end 20250131
```

每组查询参数的所有分页成功后才提交。中途失败可重跑原命令，已入库的同键记录会更新。默认每分钟最多请求 60 次，可通过 `--requests-per-minute` 调整。

## 从 MySQL 导出 CSV

下表中的路径均相对于 `--save_dir`。同步 `trade_cal` 后即可导出交易日历，同步 `daily` 后即可导出已有股票行情。两类指数产物还需准备采集范围以外的表。

| 产物与脚本 | 所需数据 | 输出文件 |
| --- | --- | --- |
| [交易日历](tools/export/trading_calendar.py) | `trade_cal` 中的开市日期 | `calendars/trade_days.csv` |
| [股票日线特征](tools/export/stock_daily.py) | `daily` 提供基础行情。可选的股票列表、每日指标、复权因子、限价、资金流及行业表 `ts_idx_industry_cons` 提供附加字段 | `features/daily/<股票代码>.csv` |
| [指数成分股](tools/export/index_universe.py) | 每日成分表 `ts_idx_index_cons`，保留当日全部成分，包括 `ST` 和 `*ST` 股票 | `universes/<指数代码>.csv` |
| [指数日线特征](tools/export/index_daily.py) | 同花顺 iFind 指数表 `ths_idx_index_daily` | `features/index/daily/<指数代码>.csv` |

四个导出脚本直接读取前面配置的 MySQL 环境变量。临时切换连接时，可用 `--host`、`--user`、`--passwd` 单独覆盖对应设置。下面的命令将文件写入 `./data`。

```bash
python3 -m tools.export.trading_calendar --save_dir ./data

python3 -m tools.export.stock_daily --save_dir ./data

python3 -m tools.export.index_universe --index_name 000906.SH --save_dir ./data
```

股票与指数导出脚本只支持日线，`--freq daily` 可以省略。处理原始 5 分钟 CSV 请使用下方的[分钟处理脚本](tools/processing/process_stock_intraday_features.py)。

**历史行情覆盖。** `ts_quotation_daily` 中每个股票代码和交易日对应一行 CSV，按日期升序写出。后来退市、戴帽以及股票名录缺失的证券都保留已有行情。每日指标、复权因子、限价和资金流按代码和日期补充，缺表或缺行时相应字段留空。历史选股资格应在下游按决策日的成分和状态判断。

行业按 `[in_date, out_date)` 匹配，空退出日表示持续有效。当天没有有效记录、分类冲突或名称无法映射时，相应行业字段留空。`Mkt_class` 仍取自股票名录快照，只在已有板块编码能匹配时填写。

导出其他指数时，将 `--index_name` 换成对应指数代码即可。成分文件按交易日、股票代码排序，仅需准备该指数的每日成分记录。指数日线特征的代码列表固定在其导出脚本中。

## 分钟数据与质量检查

分钟处理读取按股票代码命名的分钟 CSV（如 `000001.SZ.csv`），文件需含 `trade_time, open, close, high, low, vol, amount`。

```bash
python3 -m tools.processing.process_stock_intraday_features \
  --src_minute_dir ./raw/5min \
  --dst_dir ./data/features/5min

python3 -m tools.validation.check_stock_nan_percentage --input_dir ./data/features/daily
```

分钟处理从文件名提取股票代码，保留输入中的每条分钟记录和原始价格，按 `Instrument, Trade_time, Open, Close, High, Low, Volume, AMount` 的列顺序将同名 CSV 写入独立的输出目录。[分钟处理脚本](tools/processing/process_stock_intraday_features.py)

[字段缺失率统计](tools/validation/check_stock_nan_percentage.py)汇总指定目录下 CSV 的各字段空值数和占比，结果输出到终端。[缺失交易日检查](tools/validation/check_stock_missing_data.py)默认读取 `calendars/day.csv` 和 `features/*.csv`，与上表的导出路径有差异。使用结果时还需核对停牌日期格式及样本首尾缺口。

## 表与文件同步

运行前，在对应脚本中配置 MySQL 连接 `DB_URI`。

| 方向 | 用法 |
| --- | --- |
| [表 → 文件](tools/sync/table_to_file.py) | 用 `--table_name` 指定源表，`--export_file` 指定输出的 CSV 或 XLSX 文件 |
| [文件 → 表](tools/sync/file_to_table.py) | 用 `--src_file` 指定含 iFind 原始字段的 CSV 或 Excel 文件。脚本映射列名后，将数据追加到 `ths_idx_index_daily` |

```bash
python3 -m tools.sync.table_to_file --table_name ts_basic_stock_list --export_file ./stock_list.csv
python3 -m tools.sync.file_to_table --src_file ./ifind_index_daily.csv
```

## 其他数据工具

| 工具 | 用途与前提 |
| --- | --- |
| [抓取 iFind 指数数据](tools/ingest/fetch_ifind_index.py) | 使用 iFind 访问 Token 将指数日线写入 CSV，供上面的文件导入命令使用 |
| [历史指数成分加工草稿](tools/processing/process_index_constituents.py) | 根据成分详情、历史进出记录和日历生成每日成分，使用前需调整本机路径并校正历史还原逻辑 |

<details>
<summary>已有脚本和定时任务如何迁移</summary>

将 `python3 -m` 后的模块名按下表替换。股票与指数日线导出的 `--freq` 只接受 `daily`，可省略。

| 旧模块 | 新模块 |
| --- | --- |
| `tools.collection.collect_stock_calendar` | `tools.export.trading_calendar` |
| `tools.collection.collect_stock_features` | `tools.export.stock_daily` |
| `tools.collection.collect_index_features` | `tools.export.index_daily` |
| `tools.collection.collect_index_stocks` | `tools.export.index_universe` |
| `tools.operations.export_db_to_file` 或 `tools.export.table` | `tools.sync.table_to_file` |
| `tools.crawler.fetch_index_features_from_ths` | `tools.ingest.fetch_ifind_index` |
| `tools.operations.import_file_to_db` 或 `tools.ingest.load_ifind_index` | `tools.sync.file_to_table` |

</details>
