"""按上市区间、交易日历和全天停牌记录检查已有股票日线文件。"""

import argparse
import sys
from collections import Counter
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path

import pandas as pd


CSV_NULLS = {"", "NULL", r"\N"}
DEFAULT_CALENDAR_FILE = "calendars/trade_days.csv"
DEFAULT_FEATURE_DIR = "features/stock/daily"
DEFAULT_STOCK_LIST_FILE = "reference/stock_list.csv"
DEFAULT_SUSPEND_FILE = "reference/suspend_d.csv"


@lru_cache(maxsize=32768)
def iso_day(value):
    """统一 Tushare 的 YYYYMMDD 和导出文件的 YYYY-MM-DD。"""
    text = value.strip()
    fmt = "%Y%m%d" if len(text) == 8 else "%Y-%m-%d"
    try:
        day = datetime.strptime(text, fmt)
        if day.strftime(fmt) == text:
            return day.date().isoformat()
    except ValueError:
        pass
    raise ValueError(f"无效日期 {value!r}，应为 YYYYMMDD 或 YYYY-MM-DD")


def csv_days(values, path):
    """解析日期，格式错误时报告文件路径和列名。"""
    try:
        return values.map(iso_day)
    except ValueError as exc:
        raise ValueError(f"{path} 的 {values.name} 列：{exc}") from exc


def read_csv_columns(path, columns):
    """按文本读取指定列，保留原始日期和空值标记供校验。"""
    return pd.read_csv(path, usecols=columns, dtype=str, keep_default_na=False)


def read_trading_calendar(path, exchange):
    calendar = read_csv_columns(path, ["Exchange", "Date"])
    days = csv_days(calendar.loc[calendar["Exchange"] == exchange, "Date"], path)
    if days.empty:
        raise ValueError(f"交易日历中没有 {exchange} 的开市日期")
    return days


def read_stock_delist_dates(path):
    """按股票代码记录摘牌日，已标记退市但日期待核实的记录取 None。"""
    frame = read_csv_columns(
        path, lambda col: col in ("ts_code", "list_status", "delist_date")
    )
    for field in ("ts_code", "delist_date"):
        if field not in frame:
            raise ValueError(f"{path} 缺少 {field} 列")
    codes = frame["ts_code"].str.strip()
    if codes.str.upper().isin(CSV_NULLS).any() or codes.duplicated().any():
        raise ValueError(f"{path} 的股票代码为空或重复")
    dates = frame["delist_date"]
    known = ~dates.str.strip().str.upper().isin(CSV_NULLS)
    delist_dates = dict(zip(codes[known], csv_days(dates[known], path)))
    if "list_status" in frame:
        retired = frame["list_status"].str.strip().str.upper().eq("D")
        delist_dates.update(dict.fromkeys(codes[retired & ~known], None))
    return delist_dates


def read_full_day_suspensions(path):
    events = read_csv_columns(
        path, ["ts_code", "trade_date", "suspend_type", "suspend_timing"]
    )
    events["trade_date"] = csv_days(events["trade_date"], path)
    no_timing = events["suspend_timing"].str.strip().str.upper().isin(CSV_NULLS)
    full_day = events.loc[(events["suspend_type"] == "S") & no_timing]
    return {
        code: set(dates) for code, dates in full_day.groupby("ts_code")["trade_date"]
    }


class DataQualityChecker:
    def __init__(
        self,
        data_dir,
        exchange="SSE",
        calendar_file=DEFAULT_CALENDAR_FILE,
        suspend_file=None,
        feature_dir=DEFAULT_FEATURE_DIR,
        start_date=None,
        end_date=None,
        stock_list_file=None,
    ):
        root = Path(data_dir)
        self.feature_dir = root / feature_dir
        self.failed_files = 0
        self.valid_files = 0
        self.skipped_reasons = Counter()

        days = read_trading_calendar(root / calendar_file, exchange)
        self.start_date = iso_day(start_date) if start_date else days.min()
        self.end_date = iso_day(end_date) if end_date else days.max()
        self.calendar = set(days[days.between(self.start_date, self.end_date)])
        if not self.calendar:
            raise ValueError(
                f"指定区间 {self.start_date} 至 {self.end_date} 内没有可校验的交易日"
            )

        self.delist_dates = {}
        stock_list_path = root / (stock_list_file or DEFAULT_STOCK_LIST_FILE)
        if stock_list_file is not None or stock_list_path.exists():
            self.delist_dates = read_stock_delist_dates(stock_list_path)
        else:
            print(
                f"缺少股票名录 {stock_list_path}，退市后的开市日可能计为缺失。",
                file=sys.stderr,
            )

        self.suspensions = {}
        suspend_path = root / (suspend_file or DEFAULT_SUSPEND_FILE)
        if suspend_file is not None or suspend_path.exists():
            self.suspensions = read_full_day_suspensions(suspend_path)
        else:
            print(
                "未提供停复牌记录，报告中的行情缺口仍需核对全天停牌。", file=sys.stderr
            )

    def get_trading_days(self, start_date, end_date):
        return {d for d in self.calendar if start_date <= d <= end_date}

    def get_suspend_days(self, ts_code, start_date, end_date):
        return {
            d for d in self.suspensions.get(ts_code, ()) if start_date <= d <= end_date
        }

    def _stock_check_interval(self, code, data_dates, listed):
        """返回含首尾的检查区间，已摘牌股票的上限为生效日前一天。"""
        start = max(self.start_date, listed) if listed else self.start_date
        end = self.end_date
        if code in self.delist_dates:
            delisted = self.delist_dates[code]
            if not delisted:
                raise ValueError("股票已退市，摘牌生效日待核实")
            if listed and delisted < listed:
                raise ValueError(f"摘牌生效日 {delisted} 早于上市日 {listed}")
            if data_dates and max(data_dates) >= delisted:
                raise ValueError(f"摘牌生效日 {delisted} 当天或之后仍有行情，请核实")
            if delisted <= end:
                delist_day = datetime.strptime(delisted, "%Y-%m-%d").date()
                end = (delist_day - timedelta(days=1)).isoformat()
        return start, end

    def _check_dates(self, code, data_dates, listed=None):
        start, end = self._stock_check_interval(code, data_dates, listed)
        trading = self.get_trading_days(start, end)
        suspended = trading & self.get_suspend_days(code, start, end)
        expected = trading - suspended
        missing = expected - data_dates
        return {
            "ts_code": code,
            "start_date": start,
            "end_date": end,
            "trading_days": len(trading),
            "suspend_days": len(suspended),
            "expected_days": len(expected),
            "data_days": len(trading & data_dates),
            "missing_cnt": len(missing),
            "missing_days": sorted(missing),
            "missing_ratio": len(missing) / len(expected) if expected else 0.0,
        }

    def check_single_stock(self, stock_file):
        path = Path(stock_file)
        frame = read_csv_columns(path, lambda col: col in ("Date", "List_date"))
        if "Date" not in frame:
            raise ValueError("缺少 Date 字段")
        if frame.empty:
            raise ValueError("行情文件没有数据行")
        listed = None
        if "List_date" in frame:
            listed_dates = csv_days(frame["List_date"].drop_duplicates(), path).unique()
            if len(listed_dates) > 1:
                raise ValueError("行情文件中有多个上市日期")
            listed = listed_dates[0]
        return self._check_dates(path.stem, set(csv_days(frame["Date"], path)), listed)

    def check_all_stocks(self):
        """扫描已有日线文件，返回上市有效期与检查区间有共同开市日的股票结果。"""
        if not self.feature_dir.is_dir():
            raise FileNotFoundError(f"行情目录不存在：{self.feature_dir}")
        self.valid_files = self.failed_files = 0
        self.skipped_reasons.clear()
        first_open, last_open = min(self.calendar), max(self.calendar)
        results = []
        for path in sorted(self.feature_dir.glob("*.csv")):
            try:
                result = self.check_single_stock(path)
            except (OSError, ValueError) as exc:
                print(f"文件检查失败 {path}：{exc}", file=sys.stderr)
                self.failed_files += 1
                continue
            self.valid_files += 1
            if result["trading_days"]:
                results.append(result)
            elif result["start_date"] > last_open:
                self.skipped_reasons["上市日晚于区间最后一个开市日"] += 1
            elif result["end_date"] < first_open:
                self.skipped_reasons["区间首个开市日时已摘牌"] += 1
            else:
                self.skipped_reasons["上市有效期内没有区间开市日"] += 1
        return results

    @staticmethod
    def summary(results):
        expected = sum(r["expected_days"] for r in results)
        missing = sum(r["missing_cnt"] for r in results)
        stocks_with_missing = sum(r["missing_cnt"] > 0 for r in results)
        return {
            "total_stocks": len(results),
            "stocks_with_missing": stocks_with_missing,
            "stocks_with_missing_ratio": (
                stocks_with_missing / len(results) if results else None
            ),
            "expected_records": expected,
            "missing_records": missing,
            "missing_day_ratio": missing / expected if expected else None,
        }

    def print_report(self, results, topk, show_dates=False):
        total_files = self.valid_files + self.failed_files
        skipped = sum(self.skipped_reasons.values())
        print(
            f"检查区间  {self.start_date} 至 {self.end_date}（{len(self.calendar):,} 个开市日）"
        )
        print(
            f"日线文件  共 {total_files:,} 个，成功 {self.valid_files:,} 个，失败 {self.failed_files:,} 个"
        )
        print(f"股票数量  参检 {len(results):,} 只，未参检 {skipped:,} 只")
        for reason, count in self.skipped_reasons.items():
            print(f"          未参检原因：{reason}（{count:,} 只）")
        if not results:
            print("没有可参检的股票，无法计算缺失率。", file=sys.stderr)
            return

        stats = self.summary(results)
        print(
            f"\n缺失股票  {stats['stocks_with_missing']:,} 只 / 参检 {stats['total_stocks']:,} 只"
            f"（{stats['stocks_with_missing_ratio']:.2%}）"
        )
        if stats["expected_records"]:
            print(
                f"缺失日线  {stats['missing_records']:,} 条 / 应有 {stats['expected_records']:,} 条"
                f"（{stats['missing_day_ratio']:.2%}）"
            )
        else:
            print(
                "缺失日线  应有 0 条，缺失率不适用（区间内应检查的开市日均为全天停牌日）"
            )

        if not stats["stocks_with_missing"] or topk <= 0:
            return
        gaps = (row for row in results if row["missing_cnt"])
        top = sorted(gaps, key=lambda row: row["missing_ratio"], reverse=True)[:topk]
        print(f"\n缺失率排名（显示 {len(top):,} / {stats['stocks_with_missing']:,} 只）")
        print("股票代码   缺失天数  应有天数    缺失率  首个缺失日")
        for row in top:
            print(
                f"{row['ts_code']:<9}  {row['missing_cnt']:>8,}  {row['expected_days']:>8,}  "
                f"{row['missing_ratio']:>8.2%}  {row['missing_days'][0]}"
            )
        if show_dates:
            print("\n缺失日期（每只股票最多列出最早 10 天）")
            for row in top:
                dates = row["missing_days"][:10]
                print(f"{row['ts_code']:<9}  {'  '.join(dates[:5])}")
                if len(dates) > 5:
                    print(f"           {'  '.join(dates[5:])}")


def main():
    parser = argparse.ArgumentParser(
        description="按交易日历检查已有股票日线文件的缺失日期"
    )
    parser.add_argument("--data_dir", required=True, help="数据根目录")
    parser.add_argument(
        "--calendar_file", default=DEFAULT_CALENDAR_FILE, help="开市日历 CSV"
    )
    parser.add_argument(
        "--feature_dir", default=DEFAULT_FEATURE_DIR, help="股票日线目录"
    )
    parser.add_argument(
        "--suspend_file", help=f"停复牌 CSV，默认查找 {DEFAULT_SUSPEND_FILE}"
    )
    parser.add_argument(
        "--stock_list_file", help=f"股票名录 CSV，默认查找 {DEFAULT_STOCK_LIST_FILE}"
    )
    parser.add_argument("--start_date", help="起始日期（含，YYYY-MM-DD）")
    parser.add_argument("--end_date", help="结束日期（含，YYYY-MM-DD）")
    parser.add_argument("--topk", type=int, default=10, help="输出缺失率最高的股票数量")
    parser.add_argument(
        "--show_dates", action="store_true", help="列出排名中每只股票最早的 10 个缺失日期"
    )
    args = parser.parse_args()

    try:
        checker = DataQualityChecker(
            args.data_dir,
            calendar_file=args.calendar_file,
            feature_dir=args.feature_dir,
            suspend_file=args.suspend_file,
            start_date=args.start_date,
            end_date=args.end_date,
            stock_list_file=args.stock_list_file,
        )
        results = checker.check_all_stocks()
    except (OSError, ValueError) as exc:
        print(f"校验失败：{exc}", file=sys.stderr)
        return 1

    checker.print_report(results, args.topk, show_dates=args.show_dates)
    return 1 if checker.failed_files or not results else 0


if __name__ == "__main__":
    sys.exit(main())
