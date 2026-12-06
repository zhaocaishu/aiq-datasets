# AIQ-Datasets

A 股量化选股的数据准备工具。`aiq-tushare` 将股票基础信息、行情和交易状态同步到 MySQL，`tools/` 下的脚本负责导出 CSV、加工分钟数据和检查数据质量。表结构与脚本依赖见[基本数据](docs/基本数据.md)，整体资产规划见[数据设计](docs/数据设计.md)。

## 安装与连接

在项目根目录执行以下命令即可安装项目及全部 Python 依赖。`aiq-tushare list` 可在配置凭据前运行，查看各任务的接口名、目标表和日期要求。

```bash
pip3 install -e .
aiq-tushare list
```

准备一个已有的 MySQL 数据库，以及拥有所需接口权限的 Tushare Pro Token。若还要使用仓库中的 CSV 导出脚本，请使用库名 `stock_info`。数据库账号同步数据需要 `SELECT`、`INSERT`、`UPDATE` 权限，建表还需 `CREATE` 权限。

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

下表中的路径均相对于 `--save_dir`。同步 `trade_cal` 后即可导出交易日历。股票特征和两类指数产物还需准备采集范围以外的表。

| 产物与脚本 | 所需数据 | 输出文件 |
| --- | --- | --- |
| [交易日历](tools/collection/collect_stock_calendar.py) | `trade_cal` 中的开市日期 | `calendars/trade_days.csv` |
| [股票日线特征](tools/collection/collect_stock_features.py) | 股票列表、上述 5 项行情与资金流数据，以及外部行业表 `ts_idx_industry_cons` | `features/daily/<股票代码>.csv` |
| [指数股票池](tools/collection/collect_index_stocks.py) | 每日成分表 `ts_idx_index_cons` 和历史名称表 `ts_bak_basic`，按同日名称剔除 ST | `universes/<指数代码>.csv` |
| [指数日线特征](tools/collection/collect_index_features.py) | 同花顺 iFind 指数表 `ths_idx_index_daily` | `features/index/daily/<指数代码>.csv` |

导出脚本使用默认端口 `3306` 和固定库 `stock_info`，通过命令行参数接收主机、账号和密码。下面的例子复用前面设置的连接信息，将文件写入 `./data`。运行第二条命令前，需先导入行业表。

```bash
python3 -m tools.collection.collect_stock_calendar \
  --host "$AIQ_MYSQL_HOST" --user "$AIQ_MYSQL_USER" --passwd "$AIQ_MYSQL_PASSWORD" \
  --save_dir ./data

python3 -m tools.collection.collect_stock_features \
  --host "$AIQ_MYSQL_HOST" --user "$AIQ_MYSQL_USER" --passwd "$AIQ_MYSQL_PASSWORD" \
  --save_dir ./data --freq daily
```

股票与指数特征导出均查询日线，请使用 `--freq daily`。传入 `5min` 只会将相同的日线数据写入另一个目录。

**历史样本口径。** 股票日线导出仅纳入当前正常上市、名称不含 ST 且能匹配行业的主板、创业板和科创板股票。后来退市或当前戴帽的股票即使有早期行情，也会被整体排除。行业仅按股票代码关联，行业变更前后的记录可能使用同一标签。日线行情与辅助表按股票和日期做内连接，缺少任一辅助记录都会跳过当天。

指数股票池依赖同日历史名称，缺少名称的成分股也会被过滤。单独采集 `stock_st` 可以得到历史 ST 名单，当前股票池导出仍读取 `ts_bak_basic`。指数日线特征的代码列表固定在脚本中，该脚本的账号参数为 `-user`。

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

## 其他数据工具

| 工具 | 用途与前提 |
| --- | --- |
| [抓取 iFind 指数数据](tools/crawler/fetch_index_features_from_ths.py) | 使用 iFind 访问 Token，将指数数据写入 CSV，供后续入库 |
| [数据库导出](tools/operations/export_db_to_file.py) / [文件导入](tools/operations/import_file_to_db.py) | 在 MySQL 与 CSV、Excel 文件之间导入导出。运行前配置脚本中的 `DB_URI`，导入入口固定写入 `ths_idx_index_daily` |
| [历史指数成分加工草稿](tools/processing/process_index_constituents.py) | 根据成分详情、历史进出记录和日历生成每日成分，使用前需调整本机路径并校正历史还原逻辑 |
