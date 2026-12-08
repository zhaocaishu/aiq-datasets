"""按字段和证券统计 CSV 的缺失值。"""

import argparse
import sys
from collections import Counter, defaultdict
from pathlib import Path

import pandas as pd

if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

CODE = "Instrument"


def scan_file(path):
    """分块统计，只有整份文件成功后才将结果并入报告。"""
    rows = 0
    code = None
    non_null = Counter()
    with pd.read_csv(path, chunksize=100_000, dtype={CODE: str}) as reader:
        for frame in reader:
            if CODE in frame:
                for raw_code in frame[CODE].dropna().unique():
                    value = raw_code.strip()
                    if not value:
                        continue
                    if code is not None and value != code:
                        raise ValueError(f"{CODE} 包含多个证券代码：{code}、{value}")
                    code = value
            non_null.update(frame.count().to_dict())
            rows += len(frame)
    if not rows:
        raise ValueError("文件没有数据行")
    if CODE in non_null and code is None:
        raise ValueError(f"{CODE} 列中没有有效证券代码")
    return code or path.stem, rows, non_null


class FieldReport:
    def __init__(self, rows, missing, file_columns, failed):
        self.rows = rows
        self.missing = missing
        self.file_columns = file_columns
        self.failed = failed

    def field_summary(self):
        missing = self.missing.sum()
        top = self.missing.idxmax()
        top_count = self.missing.max()
        total_rows = self.rows.sum()
        return pd.DataFrame({
            "NaN_Count": missing,
            "NaN_Percentage(%)": missing / total_rows * 100,
            "Stocks_Affected": self.missing.gt(0).sum(),
            "Top_Stock": top.where(missing.gt(0), ""),
            "Top_Stock_NaN(%)": (top_count / top.map(self.rows) * 100).where(missing.gt(0)),
            "Top_Stock_Share(%)": top_count / missing.where(missing.gt(0)) * 100,
        }).rename_axis("Field").sort_values("NaN_Count", ascending=False, kind="mergesort")

    def stock_summary(self):
        missing = self.missing.sum(axis=1)
        cells = self.rows * self.missing.shape[1]
        return pd.DataFrame({
            "Rows": self.rows,
            "Fields_Affected": self.missing.gt(0).sum(axis=1),
            "NaN_Cells": missing,
            "NaN_Percentage(%)": missing / cells * 100,
            "Worst_Field": self.missing.idxmax(axis=1).where(missing.gt(0), ""),
            "Worst_Field_NaN(%)": (self.missing.max(axis=1) / self.rows * 100).where(missing.gt(0)),
        }).rename_axis("Stock").sort_values("NaN_Percentage(%)", ascending=False, kind="mergesort")


def scan_csv_fields(directory, expected_fields):
    if not directory.is_dir():
        raise ValueError(f"输入目录不存在或不是目录: {directory}")
    files = sorted(directory.glob("*.csv"))
    if not files:
        raise ValueError(f"输入目录中无 CSV 文件: {directory}")

    fields = dict.fromkeys(expected_fields if expected_fields is not None else ())
    rows, file_columns = Counter(), {}
    non_null = defaultdict(Counter)
    for path in files:
        try:
            code, size, valid = scan_file(path)
        except (OSError, ValueError) as exc:
            print(f"读取失败 {path}：{exc}", file=sys.stderr)
            continue
        rows[code] += size
        non_null[code].update(valid)
        fields.update(dict.fromkeys(valid))
        file_columns[path.name] = set(valid)

    failed = len(files) - len(file_columns)
    if not rows:
        raise ValueError(f"没有有效数据行，{failed} 个文件读取失败")
    rows = pd.Series(rows, dtype="int64").sort_index()
    # 每只股票的全部行减去字段非空行数，同样涵盖部分文件缺少整列的情况。
    valid_counts = (
        pd.DataFrame.from_dict(non_null, orient="index")
        .reindex(index=rows.index, columns=list(fields))
        .fillna(0)
        .astype("int64")
    )
    missing = valid_counts.rsub(rows, axis="index")
    return FieldReport(rows, missing, file_columns, failed)


def print_attribution(counts, rows, limit):
    totals = counts.sum().sort_values(ascending=False, kind="mergesort")
    print(f"\n字段缺失归因（按缺失行数降序，每个字段最多 {limit} 只）")
    if not totals.any():
        print("未发现缺失。")
        return
    print("字段  证券代码  缺失行数  该证券字段缺失率  占该字段全部缺失")
    for field, total in totals[totals.gt(0)].items():
        column = counts[field]
        for code, number in column[column.gt(0)].nlargest(limit).items():
            print(f"{field}  {code}  {number:,}  {number / rows[code]:.2%}  {number / total:.2%}")


def write_detail(path, counts, rows):
    detail = counts.copy()
    # 扩展字段也可能取名 Rows 或 Stock，保留原始字段名并确保元数据表头唯一。
    for name, values in (("Rows", rows), ("Stock", rows.index)):
        while name in detail.columns:
            name = "_" + name
        detail.insert(0, name, values)
    path.parent.mkdir(parents=True, exist_ok=True)
    detail.to_csv(path, index=False)


def calculate_nan_percentage(directory_path, expected_fields=None, *, topk=10, field_topk=3,
                             nan_detail_out=None):
    """输出缺失统计及证券归因，返回字段缺失率汇总表。"""
    if min(topk, field_topk) < 0:
        raise ValueError("topk 和 field_topk 必须为非负整数")
    directory = Path(directory_path)
    output = Path(nan_detail_out).resolve() if nan_detail_out is not None else None
    if output is not None and output.parent == directory.resolve():
        raise ValueError("明细不能写入待扫描 CSV 所在目录，可指定其他目录或子目录")

    report = scan_csv_fields(directory, expected_fields)
    summary = report.field_summary().round(4)
    print(f"成功读取 {len(report.file_columns):,} 个文件，失败 {report.failed:,} 个，"
          f"有效数据 {report.rows.sum():,} 行，涉及 {len(report.rows):,} 个证券或文件标识")
    print("\n字段汇总（缺失率）")
    print(summary.to_string(na_rep=""))
    if field_topk:
        print_attribution(report.missing, report.rows, field_topk)
    if topk:
        print("\n证券汇总（按缺失率降序）")
        print(report.stock_summary().head(topk).round(4).to_string(na_rep=""))
    for filename, columns in report.file_columns.items():
        absent = [name for name in report.missing.columns if name not in columns]
        if absent:
            print(f"{filename} 缺少字段: {', '.join(absent)}")
    if output is not None:
        write_detail(output, report.missing, report.rows)
        print(f"缺失行数明细已写入 {output}")
    if report.failed:
        raise ValueError(f"{report.failed} 个文件读取失败，以上统计仅包含成功读取的文件")
    return summary


def schema_fields(name):
    if name == "daily":
        from tools.export.stock_daily import HEADER

        return HEADER
    if name == "minute":
        from tools.processing.process_stock_intraday_features import MINUTE_COLUMNS

        return [CODE, *MINUTE_COLUMNS.values()]
    if name == "union":  # 兼容旧命令，等同于省略 --schema。
        return None
    raise argparse.ArgumentTypeError("表头类型可选 daily 或 minute")


def main():
    parser = argparse.ArgumentParser(description="统计 CSV 字段缺失率，并按证券归因")
    parser.add_argument("-i", "--input_dir", required=True, help="包含 CSV 的目录")
    parser.add_argument(
        "--schema", type=schema_fields, dest="expected_fields", metavar="{daily,minute}",
        help="额外检查股票日线或标准分钟行情表头。省略时按输入文件出现过的字段统计",
    )
    parser.add_argument("--topk", type=int, default=10, help="证券汇总显示数量（默认 10，0 关闭）")
    parser.add_argument("--field_topk", type=int, default=3, help="每个字段的归因数量（默认 3，0 关闭）")
    parser.add_argument("--nan_detail_out", help="缺失行数明细 CSV 的输出路径")
    args = parser.parse_args()
    try:
        calculate_nan_percentage(args.input_dir, args.expected_fields, topk=args.topk,
                                 field_topk=args.field_topk, nan_detail_out=args.nan_detail_out)
    except (OSError, ValueError) as exc:
        print(f"字段统计失败: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
