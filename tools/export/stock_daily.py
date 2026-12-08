import argparse
import csv
import os
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from common.database import add_mysql_arguments, connect_mysql
from common.industry import IndustryL1, IndustryL2

HEADER = [
    "Instrument",
    "Date",
    "Open",
    "Close",
    "High",
    "Low",
    "Pre_Close",
    "Change",
    "Pct_Chg",
    "Volume",
    "AMount",
    "Turnover_rate",
    "Turnover_rate_f",
    "Volume_ratio",
    "Pe",
    "Pe_ttm",
    "Pb",
    "Ps",
    "Ps_ttm",
    "Dv_ratio",
    "Dv_ttm",
    "Total_share",
    "Float_share",
    "Free_share",
    "Total_mv",
    "Circ_mv",
    "Adj_factor",
    "Up_limit",
    "Down_limit",
    "Mfd_inflow_vol_ratio",
    "Mfd_large_amount_ratio",
    "Is_st",
    "Is_suspend",
    "Mkt_class",
    "Ind_class_l1",
    "Ind_class_l2",
    "List_date",
]

MARKET_CLASSES = {"科创板": 0, "创业板": 0, "主板": 1, "中小板": 1}


def flow_ratio(unit, sizes):
    bought = " + ".join(f"flow.buy_{size}_{unit}" for size in sizes)
    sold = " + ".join(f"flow.sell_{size}_{unit}" for size in sizes)
    return f"(({bought}) - ({sold})) / NULLIF(({bought}) + ({sold}), 0)"


def daily_query(tables):
    columns = [
        "d.ts_code",
        "DATE_FORMAT(d.trade_date, '%Y-%m-%d')",
        "d.open",
        "d.close",
        "d.high",
        "d.low",
        "d.pre_close",
        "d.`change`",
        "d.pct_chg",
        "d.vol",
        "d.amount",
    ]
    joins = []
    sources = [
        (
            "ts_quotation_daily_basic",
            "b",
            [
                "b.turnover_rate",
                "b.turnover_rate_f",
                "b.volume_ratio",
                "b.pe",
                "b.pe_ttm",
                "b.pb",
                "b.ps",
                "b.ps_ttm",
                "b.dv_ratio",
                "b.dv_ttm",
                "b.total_share",
                "b.float_share",
                "b.free_share",
                "b.total_mv",
                "b.circ_mv",
            ],
        ),
        ("ts_quotation_adj_factor", "f", ["f.adj_factor"]),
        ("ts_quotation_stk_limit", "lim", ["lim.up_limit", "lim.down_limit"]),
        (
            "ts_quotation_moneyflow",
            "flow",
            [
                "flow.net_mf_vol / NULLIF(d.vol, 0)",
                flow_ratio("amount", ("lg", "elg")),
            ],
        ),
    ]
    for table, alias, fields in sources:
        if table in tables:
            joins.append(
                f"LEFT JOIN {table} {alias} ON {alias}.ts_code = d.ts_code "
                f"AND {alias}.trade_date = d.trade_date"
            )
            columns.extend(fields)
        else:
            columns.extend(["NULL"] * len(fields))
    columns.append(
        "EXISTS (SELECT 1 FROM ts_basic_stock_st st WHERE st.ts_code = d.ts_code "
        "AND st.trade_date = d.trade_date) AS Is_st"
    )
    columns.append(
        "EXISTS (SELECT 1 FROM ts_quotation_suspend_d s "
        "WHERE s.ts_code = d.ts_code AND s.trade_date = d.trade_date "
        "AND s.suspend_type = 'S' AND COALESCE(TRIM(s.suspend_timing), '') = '') AS Is_suspend"
    )
    return (
        f"SELECT {', '.join(columns)} FROM ts_quotation_daily d "
        f"{' '.join(joins)} WHERE d.ts_code = %s ORDER BY d.trade_date"
    )


def industry_date(value):
    # 统一为与日线交易日一致的 ISO 日期，再比较行业有效期。
    text = str(value).strip()
    if text.endswith(".0"):
        text = text[:-2]
    if text.endswith(" 00:00:00"):
        text = text[:-9]
    if len(text) == 8 and text.isdigit():
        fmt = "%Y%m%d"
    elif len(text) == 10 and text[4] == "-" and text[7] == "-":
        fmt = "%Y-%m-%d"
    else:
        raise ValueError(f"无法识别行业日期: {text}")
    return datetime.strptime(text, fmt).date().isoformat()


def read_industries(cursor):
    cursor.execute(
        f"SELECT ts_code, in_date, out_date, l1_name, l2_name FROM ts_idx_index_member_all"
    )
    periods = defaultdict(list)
    for code, start, end, l1, l2 in cursor:
        try:
            start = industry_date(start)
            end = industry_date(end) if end is not None and str(end).strip() else None
        except ValueError:
            continue
        level1 = IndustryL1.__members__.get((l1 or "").strip())
        level2 = IndustryL2.__members__.get((l2 or "").replace("Ⅱ", "").strip())
        classes = (
            level1.value if level1 is not None else None,
            level2.value if level2 is not None else None,
        )
        periods[code].append((start, end, classes))
    return periods


def industry_on(day, periods, list_date=None):
    """按交易日匹配行业，上市日至最早有效区间之前沿用该区间的分类。"""
    matches = {
        classes
        for start, end, classes in periods
        if start <= day and (end is None or day <= end)
    }
    if not matches and list_date and list_date <= day:
        first_in_date = min(
            (start for start, end, _ in periods if end is None or start <= end),
            default=None,
        )
        if first_in_date and day < first_in_date:
            return industry_on(first_in_date, periods)
    return matches.pop() if len(matches) == 1 else (None, None)


def write_stock_csv(path, rows, market_class, list_date, periods):
    # 成功读完整只股票后才替换原文件。临时文件位于同一目录，支持原子替换。
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        with temporary.open("x", encoding="utf-8", newline="") as stream:
            writer = csv.writer(
                stream, delimiter=",", quotechar="|", quoting=csv.QUOTE_MINIMAL
            )
            writer.writerow(HEADER)
            previous_day = None
            for row in rows:
                day = row[1]
                if day is None or day == previous_day:
                    raise ValueError(f"{path.stem} 的日线日期无效或重复: {day}")
                previous_day = day
                l1, l2 = industry_on(day, periods, list_date)
                writer.writerow((*row, market_class, l1, l2, list_date))
            if previous_day is None:
                raise ValueError(f"{path.stem} 在导出期间已没有行情记录")
        temporary.replace(path)
    finally:
        if temporary.exists():
            temporary.unlink()


class ExportCodeData:
    def __init__(self, args):
        self.connection = connect_mysql(args.host, args.user, args.passwd)

    def export_data(self, save_dir):
        directory = Path(save_dir)
        directory.mkdir(parents=True, exist_ok=True)
        with self.connection.cursor() as cursor:
            cursor.execute("SHOW TABLES")
            tables = {table for table, in cursor}

            cursor.execute(
                "SELECT s.ts_code, s.market, DATE_FORMAT(s.list_date, '%Y-%m-%d') "
                "FROM ts_basic_stock_list s "
                "WHERE s.exchange IN ('SSE', 'SZSE') "
                "AND EXISTS (SELECT 1 FROM ts_quotation_daily d WHERE d.ts_code = s.ts_code) "
                "ORDER BY s.ts_code"
            )
            securities = cursor.fetchall()
            print(f"股票名录中具有日线行情的证券共 {len(securities)} 只")
            industries = (
                read_industries(cursor) if "ts_idx_index_member_all" in tables else {}
            )
            query = daily_query(tables)

            for code, market, listed in securities:
                cursor.execute(query, (code,))
                write_stock_csv(
                    directory / f"{code}.csv",
                    cursor,
                    MARKET_CLASSES.get(market),
                    listed,
                    industries.get(code, ()),
                )

    def close(self):
        self.connection.close()


if __name__ == "__main__":
    """主程序，解析参数，并执行相关的命令"""
    parser = argparse.ArgumentParser(description="查询并保存股票日线数据")
    parser.add_argument(
        "--save_dir", required=True, type=str, help="Directory of the saved files"
    )
    parser.add_argument(
        "--freq",
        type=str,
        default="daily",
        choices=["daily"],
        help="股票日线导出频率，默认 daily",
    )
    add_mysql_arguments(parser)

    args = parser.parse_args()

    # 解析命令行中的参数，显示数据保存目录和频率
    print(
        "Begin export data, save directory: %s, freq: %s" % (args.save_dir, args.freq)
    )

    export = ExportCodeData(args)
    try:
        export.export_data(os.path.join(args.save_dir, "features", "stock", "daily"))
    finally:
        export.close()  # 确保连接被关闭

    print("End export data")
