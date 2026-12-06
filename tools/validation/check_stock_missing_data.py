"""按独立的交易日历、上市区间和全天停牌记录检查股票日线缺口。"""
import argparse
import sys
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path

import pandas as pd


CSV_NULLS = {"", "NULL", r"\N"}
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


def csv_days(values, path, *, nullable=False):
    """日期格式错误时报告来源列；仅对可空日期识别数据库导出的空值。"""
    try:
        if nullable:
            return values.map(lambda v: None if v.strip().upper() in CSV_NULLS else iso_day(v))
        return values.map(iso_day)
    except ValueError as exc:
        raise ValueError(f"{path} 的 {values.name} 列：{exc}") from exc


class DataQualityChecker:
    def __init__(self, data_dir, exchange="SSE", calendar_file="calendars/trade_days.csv",
                 suspend_file=None, feature_dir="features/daily", start_date=None,
                 end_date=None, stock_list_file=None):
        root = Path(data_dir)
        self.feature_dir = root / feature_dir
        self.failed_files = 0
        self.valid_files = 0
        self.missing_files = 0

        calendar_path = root / calendar_file
        calendar = pd.read_csv(calendar_path, dtype=str, keep_default_na=False,
                               usecols=["Exchange", "Date"])
        days = csv_days(calendar.loc[calendar["Exchange"] == exchange, "Date"], calendar_path)
        if days.empty:
            raise ValueError(f"交易日历中没有 {exchange} 的开市日期")
        self.start_date = iso_day(start_date) if start_date else days.min()
        self.end_date = iso_day(end_date) if end_date else days.max()
        self.calendar = set(days[days.between(self.start_date, self.end_date)])
        if not self.calendar:
            raise ValueError(f"指定区间 {self.start_date} 至 {self.end_date} 内没有可校验的交易日")

        self.suspensions = {}
        suspend_path = root / (suspend_file or DEFAULT_SUSPEND_FILE)
        if suspend_file is not None or suspend_path.exists():
            events = pd.read_csv(suspend_path, dtype=str, keep_default_na=False,
                                 usecols=["ts_code", "trade_date", "suspend_type", "suspend_timing"])
            events["trade_date"] = csv_days(events["trade_date"], suspend_path)
            no_timing = events["suspend_timing"].str.strip().str.upper().isin(CSV_NULLS)
            full_day = events.loc[(events["suspend_type"] == "S") & no_timing]
            self.suspensions = {code: set(dates)
                                for code, dates in full_day.groupby("ts_code")["trade_date"]}
        else:
            print("未提供停复牌记录，报告中的行情缺口仍需核对全天停牌。", file=sys.stderr)

        self.listings = None
        stock_list_path = root / (stock_list_file or DEFAULT_STOCK_LIST_FILE)
        if stock_list_file is not None or stock_list_path.exists():
            stocks = pd.read_csv(stock_list_path, dtype=str, keep_default_na=False,
                                 usecols=["ts_code", "list_date", "delist_date"])
            stocks["list_date"] = csv_days(stocks["list_date"], stock_list_path)
            stocks["delist_date"] = csv_days(stocks["delist_date"], stock_list_path, nullable=True)
            self.listings = {}
            for stock in stocks.itertuples(index=False):
                if not stock.ts_code or stock.ts_code in self.listings:
                    raise ValueError(f"股票名录代码为空或重复：{stock.ts_code!r}")
                listed, delisted = stock.list_date, stock.delist_date
                if delisted and listed > delisted:
                    raise ValueError(f"{stock.ts_code} 的退市日期早于上市日期")
                self.listings[stock.ts_code] = (listed, delisted)

    def get_trading_days(self, start_date, end_date):
        return {d for d in self.calendar if start_date <= d <= end_date}

    def get_suspend_days(self, ts_code, start_date, end_date):
        return {d for d in self.suspensions.get(ts_code, ()) if start_date <= d <= end_date}

    def _check_dates(self, code, data_dates, listed=None):
        master_listed, delisted = (self.listings or {}).get(code, (None, None))
        start = max(self.start_date, master_listed or listed or self.start_date)
        end = self.end_date
        if delisted:
            last_day = datetime.strptime(delisted, "%Y-%m-%d").date() - timedelta(days=1)
            end = min(end, last_day.isoformat())

        trading = self.get_trading_days(start, end)
        suspended = trading & self.get_suspend_days(code, start, end)
        expected = trading - suspended
        missing = expected - data_dates
        return {
            "ts_code": code, "start_date": start, "end_date": end,
            "trading_days": len(trading), "suspend_days": len(suspended),
            "expected_days": len(expected), "data_days": len(trading & data_dates),
            "missing_cnt": len(missing), "missing_days": sorted(missing),
            "missing_ratio": len(missing) / len(expected) if expected else 0.0,
        }

    def check_single_stock(self, stock_file):
        path = Path(stock_file)
        frame = pd.read_csv(path, dtype=str, keep_default_na=False,
                            usecols=lambda col: col in ("Date", "List_date"))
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
        if not self.feature_dir.is_dir():
            raise FileNotFoundError(f"行情目录不存在：{self.feature_dir}")
        files = {path.stem: path for path in self.feature_dir.glob("*.csv")}
        self.valid_files = self.failed_files = self.missing_files = 0
        results = []
        codes = self.listings if self.listings is not None else files
        for code in sorted(codes):
            if code in files:
                try:
                    result = self.check_single_stock(files[code])
                except (OSError, ValueError) as exc:
                    print(f"[ERROR] {files[code]}：{exc}", file=sys.stderr)
                    self.failed_files += 1
                    continue
                self.valid_files += 1
            else:
                result = self._check_dates(code, set())
                if result["expected_days"]:
                    self.missing_files += 1
            if result["trading_days"]:
                results.append(result)
        return results

    @staticmethod
    def summary(results):
        expected = sum(r["expected_days"] for r in results)
        missing = sum(r["missing_cnt"] for r in results)
        return {
            "total_stocks": len(results),
            "stocks_with_missing_ratio": (sum(r["missing_cnt"] > 0 for r in results) / len(results)
                                          if results else None),
            "missing_day_ratio": missing / expected if expected else None,
        }


def main():
    parser = argparse.ArgumentParser(description="按交易日历和上市区间检查股票日线缺失日期")
    parser.add_argument("--data_dir", required=True, help="数据根目录")
    parser.add_argument("--calendar_file", default="calendars/trade_days.csv", help="开市日历 CSV")
    parser.add_argument("--feature_dir", default="features/daily", help="股票日线目录")
    parser.add_argument("--suspend_file", help=f"停复牌 CSV，默认查找 {DEFAULT_SUSPEND_FILE}")
    parser.add_argument("--stock_list_file", help=f"股票名录 CSV，默认查找 {DEFAULT_STOCK_LIST_FILE}")
    parser.add_argument("--start_date", help="起始日期（含，YYYY-MM-DD）")
    parser.add_argument("--end_date", help="结束日期（含，YYYY-MM-DD）")
    parser.add_argument("--topk", type=int, default=10, help="输出缺失率最高的股票数量")
    args = parser.parse_args()

    try:
        checker = DataQualityChecker(args.data_dir, calendar_file=args.calendar_file,
                                     feature_dir=args.feature_dir, suspend_file=args.suspend_file,
                                     stock_list_file=args.stock_list_file, start_date=args.start_date,
                                     end_date=args.end_date)
        results = checker.check_all_stocks()
    except (OSError, ValueError) as exc:
        print(f"校验失败：{exc}", file=sys.stderr)
        return 1

    print(f"成功读取 {checker.valid_files} 个文件，读取失败 {checker.failed_files} 个，"
          f"名录中应有行情但缺文件 {checker.missing_files} 个")
    if not checker.valid_files or not results:
        print("没有有效行情输入或区间内没有适用股票，无法完成校验。", file=sys.stderr)
        return 1

    for key, value in checker.summary(results).items():
        print(f"{key}: {value if value is not None else 'N/A'}")
    for row in sorted(results, key=lambda r: r["missing_ratio"], reverse=True)[:args.topk]:
        print(f"{row['ts_code']} | missing_ratio={row['missing_ratio']:.4f} | "
              f"missing_cnt={row['missing_cnt']} | missing_days={row['missing_days'][:10]}")
    return 1 if checker.failed_files else 0


if __name__ == "__main__":
    sys.exit(main())
