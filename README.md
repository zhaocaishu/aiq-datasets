# AIQ-Datasets

A 股量化选股数据工具集，用于同步 Tushare 基础表、导出股票及指数日线、处理分钟行情，以及检查本地 CSV 的数据质量。以下命令均在项目根目录执行，示例数据集根目录为 `./data`。

[安装与配置](#安装与配置) · [Tushare 基础数据同步](#tushare-基础数据同步) · [股票日线与交易日历](#股票日线与交易日历) · [指数日线与成分股](#指数日线与成分股) · [分钟行情处理](#分钟行情处理) · [数据质量检查](#数据质量检查)

数据定义见[基础数据表说明](docs/基本数据.md)和[量化选股数据资产设计](docs/数据设计.md)。

## 安装与配置

```bash
pip3 install -e .
```

采集 Tushare 数据或从 MySQL 导出行情前，先配置数据库连接。数据库须已创建。

```bash
export AIQ_MYSQL_HOST='127.0.0.1'
export AIQ_MYSQL_USER='YOUR_USER'
export AIQ_MYSQL_PASSWORD='YOUR_PASSWORD'
export TUSHARE_TOKEN='YOUR_TUSHARE_TOKEN'
```

- **持久配置**　使用 Bash 时，可将上述 `export` 语句写入 `~/.bash_profile`，执行 `source ~/.bash_profile` 后在当前会话生效。
- **数据库选项**　`AIQ_MYSQL_PORT` 默认为 `3306`，`AIQ_MYSQL_DATABASE` 默认为 `stock_info`。设置 `AIQ_MYSQL_SSL_CA` 可指定 CA 文件并启用服务器证书和主机名校验。
- **连接方式**　`aiq-tushare init`、`aiq-tushare sync` 和 `tools.export` 下的导出脚本使用上述 MySQL 环境变量。仅 `sync` 需要 `TUSHARE_TOKEN`。导出脚本也可用 `--host`、`--user`、`--passwd` 覆盖连接参数。
- **表与文件传输**　两个传输脚本各自使用文件中的 `DB_URI`。运行前将其设为实际的源库或目标库。[表导出到文件](tools/sync/table_to_file.py) · [iFinD 文件导入表](tools/sync/file_to_table.py)

## Tushare 基础数据同步

1. 查看任务。此命令读取本地定义，可直接运行。

   ```bash
   aiq-tushare list
   ```

2. 初始化目标表。`init` 创建缺少的表，检查已有表的存储引擎、采集字段和业务唯一键。建表需要 `CREATE` 权限。可指定单个任务、多个任务或单独使用 `all`。

   ```bash
   aiq-tushare init all
   # 仅初始化指定的表
   aiq-tushare init daily adj_factor
   ```

3. 同步数据。`sync` 接受与 `init` 相同的任务名，数据库账户需要 `SELECT`、`INSERT` 和 `UPDATE` 权限。

   ```bash
   # 更新股票名录快照
   aiq-tushare sync stock_basic

   # 同步申万行业归属的当前及历史记录。可追加 --codes 000001.SZ 600000.SH 限定股票
   aiq-tushare sync index_member_all

   # 同步 2025-02-05 当天的停复牌记录
   aiq-tushare sync suspend_d --start 20250205

   # 同步两只股票在指定区间的日线和复权因子
   aiq-tushare sync daily adj_factor --start 20250205 --end 20250207 \
     --codes 000001.SZ 600000.SH

   # 同步全部任务，日期区间仅对按日期采集的任务生效
   aiq-tushare sync all --start 20250101 --end 20250131
   ```

| 任务 | MySQL 目标表 | 数据内容 |
| --- | --- | --- |
| `stock_basic` | `ts_basic_stock_list` | 沪、深、北三所股票名录，涵盖上市（`L`）、退市（`D`）和暂停上市（`P`） |
| `index_member_all` | `ts_idx_index_member_all` | 股票所属的申万一级至三级行业，含纳入日期、剔除日期及最新标志。[Tushare 接口说明](https://tushare.pro/document/2?doc_id=335) |
| `trade_cal` | `ts_basic_trade_cal` | 沪深交易日历，含开市日和休市日 |
| `daily` | `ts_quotation_daily` | 未复权股票日线 |
| `daily_basic` | `ts_quotation_daily_basic` | 估值、换手率、股本和市值 |
| `adj_factor` | `ts_quotation_adj_factor` | 日线复权因子 |
| `stk_limit` | `ts_quotation_stk_limit` | 每日涨跌停价 |
| `moneyflow` | `ts_quotation_moneyflow` | 个股每日资金流向 |
| `stock_st` | `ts_basic_stock_st` | 每日 ST 股票名单 |
| `suspend_d` | `ts_quotation_suspend_d` | 停复牌事件及日内停牌时段 |

- **日期**　`stock_basic` 更新采集时点的股票名录，`index_member_all` 同步当前及历史行业归属，两者均无需日期。其余任务必须指定 `--start YYYYMMDD`。省略 `--end` 时仅同步当天，指定时包含起止两日。
- **股票范围**　`--codes` 接受一个或多个以空格分隔的股票代码。`trade_cal` 按交易所采集，包含该任务的命令（含 `sync all`）无法使用 `--codes`。
- **重复同步**　每次执行都会重新请求接口。每组查询参数的所有分页成功后提交事务，按业务唯一键新增或更新记录。本次未返回的已有记录仍保留。默认每分钟最多请求 60 次，可用 `--requests-per-minute` 调整。

## 股票日线与交易日历

### 导出行情和日历

```bash
python3 -m tools.export.trading_calendar --save_dir ./data
python3 -m tools.export.stock_daily --save_dir ./data
```

| 输出文件（相对于 `--save_dir`） | 范围 |
| --- | --- |
| `calendars/trade_days.csv` | 从 `ts_basic_trade_cal` 提取开市记录，字段为 `Exchange` 和 `Date`。[交易日历脚本](tools/export/trading_calendar.py) |
| `features/stock/daily/<股票代码>.csv` | 导出股票名录与日线表均有记录的沪深股票，按代码分文件、按交易日升序排列。保留退市、暂停上市及 ST 股票的历史行情，新旧证券代码分别匹配。[股票日线脚本](tools/export/stock_daily.py) |

- **必需表**　股票日线导出依赖 `ts_basic_stock_list`、`ts_quotation_daily`、`ts_basic_stock_st` 和 `ts_quotation_suspend_d`。
- **补充字段**　每日指标、复权因子、涨跌停价和资金流向按股票代码与交易日关联。辅助表或当日记录缺失时，对应字段留空。
- **文件更新**　每只股票写入成功后替换同名 CSV，目录中其他股票的文件保留。股票和指数日线导出均可省略 `--freq`，取值仅支持 `daily`。

| 日线字段 | 定义 |
| --- | --- |
| `Is_st` | 当日 ST 名单中有该股票为 `1`，其余为 `0`。该标志依赖历史名单的完整性。 |
| `Is_suspend` | 全天停牌标志，仅标注已有日线。成交量或成交额任一大于 0 时记为 `0`。其余情况下，若当日有 `suspend_type='S'` 且 `suspend_timing` 为空的记录，则记为 `1`，否则记为 `0`。 |
| `Mfd_inflow_vol_ratio` | 净流入量占成交量的比例，按 `moneyflow.net_mf_vol / NULLIF(daily.vol, 0)` 计算，两者单位均为手。 |
| `Mfd_large_amount_ratio` | 分别合计大单与特大单的买入、卖出金额，按 `(买入金额 − 卖出金额) / (买入金额 + 卖出金额)` 计算。 |
| `Mkt_class` | 按名录快照的板块编码。科创板、创业板为 `0`，主板、中小板为 `1`，其他值留空。 |
| `Ind_class_l1`、`Ind_class_l2` | 按交易日匹配申万行业表 `ts_idx_index_member_all` 的有效区间，含纳入日和剔除日，`out_date` 为空表示持续有效。一级、二级行业分别取当日有效记录中可识别的非空编码。某一级只有一个不同编码时导出该值，有多个不同编码或没有可识别编码时，该级留空。当日无有效记录时，两级均留空。 |
| `List_date` | 股票名录中的上市日期，格式为 `YYYY-MM-DD`，源值缺失时留空。 |

两个资金流向比例在分母为零或任一输入缺失时均留空。

### 导出质量检查参考文件

交易日覆盖检查用股票名录确定摘牌日期，用停复牌记录扣除全天停牌日。以下命令将两张表全量导出到默认参考目录。输出目录须已存在，文件支持 `.csv` 和 `.xlsx`，省略扩展名时补 `.csv`。

```bash
mkdir -p ./data/reference
python3 -m tools.sync.table_to_file --table_name ts_basic_stock_list \
  --export_file ./data/reference/stock_list.csv
python3 -m tools.sync.table_to_file --table_name ts_quotation_suspend_d \
  --export_file ./data/reference/suspend_d.csv
```

## 指数日线与成分股

### 采集、导入和导出指数日线

1. **按月采集到 CSV**　月份格式为 `YYYY-MM`，指数代码以英文逗号分隔。输出文件中已有记录的月份会整月跳过，补采该月应指定新文件。单月请求失败或无数据时继续处理后续月份，最终按日期和指数代码去重、排序。[iFinD 采集脚本](tools/ingest/fetch_ifind_index.py)

   ```bash
   export IFIND_TOKEN='YOUR_IFIND_TOKEN'
   python3 -m tools.ingest.fetch_ifind_index --start 2025-01 --end 2025-03 \
     --codes 000300.SH,000903.SH,000905.SH,000906.SH,000852.SH \
     --token "$IFIND_TOKEN" --output ./ifind_index_daily.csv
   ```

2. **追加到 MySQL**　导入脚本将 CSV 或 Excel 中的 iFinD 原始字段映射到 `ths_idx_index_daily`。重复导入同一指数同一交易日的记录时，若有相应唯一约束则报错，否则可能产生重复记录。

   ```bash
   python3 -m tools.sync.file_to_table --src_file ./ifind_index_daily.csv
   ```

3. **导出指数日线**　脚本固定导出上述五个指数，分别写入 `features/index/daily/<指数代码>.csv`。源表列顺序须与 CSV 表头一致，计算时间序列指标前应按交易日期排序。[指数日线脚本](tools/export/index_daily.py)

   ```bash
   python3 -m tools.export.index_daily --save_dir ./data
   ```

### 导出每日指数成分股

```bash
python3 -m tools.export.index_universe --index_name 000906.SH --save_dir ./data
```

每日成分股来自外部表 `ts_idx_index_cons`。输出 `universes/<指数代码>.csv` 包含该指数各交易日的全部成分股（含 ST），按交易日、股票代码升序排列。[成分股导出脚本](tools/export/index_universe.py)

仓库另附固定输入路径的历史成分股处理示例。该示例从当前名单正序回放历史调整，可能提前纳入成分股。[历史成分股示例](tools/processing/process_index_constituents.py)

## 分钟行情处理

```bash
python3 -m tools.processing.process_stock_intraday_features
```

脚本直接处理本地 CSV，保留原始价格和采样频率，无需连接 MySQL 或读取复权因子。[分钟行情脚本](tools/processing/process_stock_intraday_features.py)

| 项目 | 默认目录 | 字段 |
| --- | --- | --- |
| 输入（`--src_minute_dir`） | `./raw_data/stock/5min/` | 每只股票一个 CSV，必需列为 `trade_time, open, close, high, low, vol, amount` |
| 输出（`--dst_dir`） | `./data/features/stock/5min/` | 保留文件名，以文件名中的股票代码填充 `Instrument`。其余列依次为 `Trade_time, Open, Close, High, Low, Volume, AMount` |

## 数据质量检查

交易日覆盖检查按股票定位缺少日线的交易日。字段缺失率检查按字段和证券代码统计已有记录中的缺失值。两项检查均在终端输出报告，正常完成时返回 `0`，输入无效、文件处理失败或无法统计时返回非零退出码。

### 交易日覆盖检查

```bash
# 检查日历覆盖的全部日期
python3 -m tools.validation.check_stock_daily_coverage --data_dir ./data

# 检查指定区间，列出缺失率最高的 20 只股票及其缺失日期样例
python3 -m tools.validation.check_stock_daily_coverage --data_dir ./data \
  --start_date 2008-01-01 --end_date 2025-12-31 --topk 20 --show_dates
```

| 参数 | 默认路径（相对于 `--data_dir`） | 读取字段 |
| --- | --- | --- |
| `--feature_dir` | `features/stock/daily/` | 按文件名识别股票。`Date` 必需，`List_date` 可选 |
| `--calendar_file` | `calendars/trade_days.csv` | `Exchange, Date`，取上交所（`SSE`）开市日 |
| `--stock_list_file` | `reference/stock_list.csv` | `ts_code, delist_date`，可选 `list_status` |
| `--suspend_file` | `reference/suspend_d.csv` | `ts_code, trade_date, suspend_type, suspend_timing` |

1. **参检范围**　只检查日线目录中已有的 CSV。成功处理的股票中，上市有效期与检查区间至少有一个共同开市日的计入参检，其余按未参检原因列出。股票名录用于匹配摘牌日期。
2. **应有交易日**　在指定区间内取上交所开市日，限定在上市有效期内，再扣除全天停牌日。检查区间包含起止两天，上市日计入有效期，摘牌生效日排除。缺少 `List_date` 列时从检查起始日算起。日历含未来日期时，可用 `--end_date` 指定本批数据的截止日。
3. **参考文件**　默认股票名录或停复牌文件缺失时，程序提示后继续。相应的退市后日期或全天停牌日可能被计入缺失。显式指定的参考文件必须存在。
4. **日期校验**　接受 `YYYYMMDD` 和 `YYYY-MM-DD`。`Date`、`trade_date` 须有有效值。日线含 `List_date` 列时，每行须填写同一有效上市日。已标记退市但缺少摘牌日期，或摘牌生效日及以后仍有行情时，该股票文件报错。停牌时段允许以空白、`NULL` 或 `\N` 表示缺失。

| 报告指标 | 计算口径 |
| --- | --- |
| 缺失股票占比 | 至少缺一天日线的股票数 ÷ 参检股票数 |
| 日线记录缺失率 | 所有参检股票的缺失记录总数 ÷ 应有记录总数，每只股票每个应有交易日计一条。应有记录总数为零时显示「不适用」 |
| 个股缺失率 | 该股缺少日线的应有交易日数 ÷ 该股应有交易日数。应有交易日数为零时记为零 |

明细仅列出存在缺口的股票，按个股缺失率降序排列，默认显示前 10 只及各自的首个缺失日。`--topk` 调整数量，设为 `0` 仅显示汇总。`--show_dates` 展开排名中每只股票最早的 10 个缺失日期。[交易日覆盖检查脚本](tools/validation/check_stock_daily_coverage.py)

### 字段缺失率检查

```bash
# 股票日线标准字段及扩展列
python3 -m tools.validation.check_stock_misssing_values --input_dir ./data/features/stock/daily --schema daily

# 分钟行情标准字段及扩展列
python3 -m tools.validation.check_stock_misssing_values --input_dir ./data/features/stock/5min --schema minute

# 通用 CSV，按实际字段并集统计（以指数日线为例）
python3 -m tools.validation.check_stock_misssing_values --input_dir ./data/features/index/daily

# 保存 Markdown 报告和完整缺失计数 CSV
python3 -m tools.validation.check_stock_misssing_values --input_dir ./data/features/stock/daily \
  --schema daily --topk 20 --field_topk 5 \
  --nan_detail_out ./data/field_missing_counts.csv > ./data/field_missing_report.md
```

1. **统计范围**　扫描输入目录当前层级的 CSV。省略 `--schema` 时取成功读取文件的字段并集，指定 `daily` 或 `minute` 时再加入对应标准字段。文件缺少整列时，该文件的全部行均计入该字段的缺失数。
2. **证券归属**　每个文件按 `Instrument` 中唯一有效的证券代码归集，同一代码的多个文件合并统计。缺少该列时使用文件名（不含扩展名）。列存在但没有有效代码或包含多个代码时，该文件报错。
3. **缺失判定与计算**　空字段、`NaN`、`NULL` 等按 pandas 默认规则计为缺失，仅含空格的字符串和字面值 `\N` 按文本处理。字段缺失率为该字段的缺失行数除以成功读取的总行数。个股缺失率为该证券的缺失单元格数除以该证券行数与参检字段数的乘积。
4. **检查报告**　默认以 Markdown 格式写入标准输出，使用管道表格展示统计结果，可重定向至 `.md` 文件。报告先显示检查概况，再列出有缺失的字段和证券。字段汇总标出该字段缺失行数最多的证券。证券按个股缺失率降序排列，`--topk` 默认显示前 10 只，设为 `0` 可关闭证券排名。
5. **展开明细**　`--field_topk N` 默认为 `0`。设为正数时，每个字段按缺失行数列出前 N 只证券，同时显示该字段在各证券内的缺失率，以及各证券占该字段总缺失行数的比例。缺少整列的文件按缺失字段组合分组，每组最多显示 3 个文件名，超过时标注其余文件数。
6. **导出计数**　`--nan_detail_out` 导出的 CSV 包含全部参检证券和字段。每行列出证券代码（`Stock`）、该证券总行数（`Rows`）和各字段的缺失行数。输出可写入输入目录的子目录或其他目录。[字段缺失率检查脚本](tools/validation/check_stock_misssing_values.py)
