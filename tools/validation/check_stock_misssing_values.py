"""按字段和证券统计 CSV 的缺失值。"""

import argparse
import sys
from collections import Counter, defaultdict
from html import escape
from pathlib import Path

import pandas as pd

CODE = "Instrument"
MARKDOWN_ESCAPES = str.maketrans({char: "\\" + char for char in "\\|`*_[]~"})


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
        return (
            pd.DataFrame(
                {
                    "NaN_Count": missing,
                    "NaN_Percentage(%)": missing / total_rows * 100,
                    "Stocks_Affected": self.missing.gt(0).sum(),
                    "Top_Stock": top.where(missing.gt(0), ""),
                    "Top_Stock_NaN(%)": (top_count / top.map(self.rows) * 100).where(
                        missing.gt(0)
                    ),
                    "Top_Stock_Share(%)": top_count
                    / missing.where(missing.gt(0))
                    * 100,
                }
            )
            .rename_axis("Field")
            .sort_values("NaN_Count", ascending=False, kind="mergesort")
        )

    def stock_summary(self):
        missing = self.missing.sum(axis=1)
        cells = self.rows * self.missing.shape[1]
        return (
            pd.DataFrame(
                {
                    "Rows": self.rows,
                    "Fields_Affected": self.missing.gt(0).sum(axis=1),
                    "NaN_Cells": missing,
                    "NaN_Percentage(%)": missing / cells * 100,
                    "Worst_Field": self.missing.idxmax(axis=1).where(missing.gt(0), ""),
                    "Worst_Field_NaN(%)": (
                        self.missing.max(axis=1) / self.rows * 100
                    ).where(missing.gt(0)),
                }
            )
            .rename_axis("Stock")
            .sort_values("NaN_Percentage(%)", ascending=False, kind="mergesort")
        )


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


def percent(value):
    """保留两位小数，极小的非零缺失率也能在终端区分。"""
    if 0 < value < 0.01:
        return "<0.01%"
    if 99.99 < value < 100:
        return ">99.99%"
    return f"{value:.2f}%"


def markdown_text(value):
    text = escape(str(value), quote=False).translate(MARKDOWN_ESCAPES)
    return "<br>".join(text.splitlines())


def print_table(headers, rows, numeric_columns):
    def print_row(cells):
        print("| " + " | ".join(cells) + " |")

    print_row(headers)
    print_row("---:" if i in numeric_columns else "---" for i in range(len(headers)))
    for row in rows:
        print_row(markdown_text(value) for value in row)


def print_attribution(report, fields, limit):
    print(f"\n## 字段缺失来源（每个字段按缺失行数取前 {limit} 个证券）\n")
    rows = []
    for field, total in fields["NaN_Count"].items():
        counts = report.missing[field]
        for rank, (code, count) in enumerate(
            counts[counts.gt(0)].nlargest(limit).items()
        ):
            rows.append(
                (
                    field if rank == 0 else "",
                    code,
                    f"{count:,}",
                    percent(100 * count / report.rows[code]),
                    percent(100 * count / total),
                )
            )
    print_table(
        ("字段", "证券代码", "缺失行数", "证券内缺失率", "占字段缺失"), rows, {2, 3, 4}
    )


def print_missing_columns(report):
    groups = defaultdict(list)
    for filename, columns in report.file_columns.items():
        absent = tuple(
            field for field in report.missing.columns if field not in columns
        )
        if absent:
            groups[absent].append(filename)
    if not groups:
        return
    print(f"\n## 整列缺失（共 {sum(map(len, groups.values())):,} 个文件）\n")
    rows = []
    for fields, filenames in sorted(
        groups.items(), key=lambda item: len(item[1]), reverse=True
    ):
        shown = filenames[:3]
        remaining = len(filenames) - len(shown)
        suffix = f"（另 {remaining:,} 个）" if remaining else ""
        rows.append(("、".join(fields), f"{len(filenames):,}", "、".join(shown) + suffix))
    print_table(("缺失字段", "文件数", "文件名示例"), rows, {1})


def print_report(report, summary, topk, field_topk):
    fields = summary.loc[summary["NaN_Count"].gt(0)]
    total_rows = int(report.rows.sum())
    total_cells = total_rows * len(summary)
    missing_cells = int(fields["NaN_Count"].sum())
    print("# 字段缺失率报告\n")
    print(f"- **文件读取**　成功 {len(report.file_columns):,} 个，失败 {report.failed:,} 个")
    print(
        f"- **检查范围**　{len(report.rows):,} 个证券，{total_rows:,} 行，{len(summary):,} 个字段"
    )
    if not missing_cells:
        print("- **检查结果**　成功读取的数据中未发现缺失值。")
        return
    affected = int(report.missing.any(axis=1).sum())
    print(
        f"- **缺失情况**　{missing_cells:,} / {total_cells:,} 个单元格"
        f"（{percent(100 * missing_cells / total_cells)}），涉及 {len(fields):,} 个字段、{affected:,} 个证券"
    )

    print("\n## 字段缺失（按缺失率降序）\n")
    print_table(
        ("字段", "缺失行数", "缺失率", "涉及证券数", "缺失行数最多的证券"),
        (
            (
                field,
                f"{row['NaN_Count']:,}",
                percent(row["NaN_Percentage(%)"]),
                f"{row['Stocks_Affected']:,}",
                row["Top_Stock"],
            )
            for field, row in fields.iterrows()
        ),
        {1, 2, 3},
    )
    if topk:
        stocks = report.stock_summary().head(min(topk, affected))
        print(f"\n## 证券缺失（按缺失率降序，显示 {len(stocks):,} / {affected:,} 个）\n")
        print_table(
            (
                "证券代码",
                "记录行数",
                "缺失单元格",
                "缺失率",
                "缺失最多的字段",
                "该字段缺失率",
            ),
            (
                (
                    code,
                    f"{row['Rows']:,}",
                    f"{row['NaN_Cells']:,}",
                    percent(row["NaN_Percentage(%)"]),
                    row["Worst_Field"],
                    percent(row["Worst_Field_NaN(%)"]),
                )
                for code, row in stocks.iterrows()
            ),
            {1, 2, 3, 5},
        )
    if field_topk:
        print_attribution(report, fields, field_topk)
    print_missing_columns(report)


def write_detail(path, counts, rows):
    detail = counts.copy()
    # 扩展字段也可能取名 Rows 或 Stock，保留原始字段名并确保元数据表头唯一。
    for name, values in (("Rows", rows), ("Stock", rows.index)):
        while name in detail.columns:
            name = "_" + name
        detail.insert(0, name, values)
    path.parent.mkdir(parents=True, exist_ok=True)
    detail.to_csv(path, index=False)


def calculate_nan_percentage(
    directory_path, expected_fields=None, *, topk=10, field_topk=0, nan_detail_out=None
):
    """输出缺失统计及证券归因，返回字段缺失率汇总表。"""
    if min(topk, field_topk) < 0:
        raise ValueError("topk 和 field_topk 必须为非负整数")
    directory = Path(directory_path)
    output = Path(nan_detail_out).resolve() if nan_detail_out is not None else None
    if output is not None and output.parent == directory.resolve():
        raise ValueError("明细不能写入待扫描 CSV 所在目录，可指定其他目录或子目录")

    report = scan_csv_fields(directory, expected_fields)
    summary = report.field_summary()
    print_report(report, summary, topk, field_topk)
    if output is not None:
        write_detail(output, report.missing, report.rows)
        print(f"\n**缺失计数明细**　{markdown_text(output)}")
    if report.failed:
        raise ValueError(
            f"{report.failed} 个文件读取失败，以上统计仅包含成功读取的文件"
        )
    return summary.round(4)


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
        "--schema",
        type=schema_fields,
        dest="expected_fields",
        metavar="{daily,minute}",
        help="额外检查股票日线或标准分钟行情表头。省略时按输入文件出现过的字段统计",
    )
    parser.add_argument(
        "--topk", type=int, default=10, help="证券汇总显示数量（默认 10，0 关闭）"
    )
    parser.add_argument(
        "--field_topk",
        type=int,
        default=0,
        help="展开各字段缺失行数最多的前 N 个证券（默认不展开）",
    )
    parser.add_argument("--nan_detail_out", help="缺失行数明细 CSV 的输出路径")
    args = parser.parse_args()
    try:
        calculate_nan_percentage(
            args.input_dir,
            args.expected_fields,
            topk=args.topk,
            field_topk=args.field_topk,
            nan_detail_out=args.nan_detail_out,
        )
    except (OSError, ValueError) as exc:
        print(f"字段统计失败: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
