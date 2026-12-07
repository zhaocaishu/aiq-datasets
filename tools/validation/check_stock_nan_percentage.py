"""汇总 CSV 字段缺失率，整列缺失的文件按该文件的行数计入。"""

import argparse
import sys
from collections import Counter
from pathlib import Path

import pandas as pd


def calculate_nan_percentage(directory_path, expected_fields=None):
    """统计提供的预期字段以及输入 CSV 中出现的全部字段。"""
    directory = Path(directory_path)
    if not directory.is_dir():
        raise ValueError(f"输入目录不存在或不是目录: {directory}")
    files = sorted(directory.glob("*.csv"))
    if not files:
        raise ValueError(f"输入目录中无 CSV 文件: {directory}")

    # 累加非空数，所有文件读完后，用总行数减去非空数即可涵盖缺列。
    non_null_counts = Counter()
    if expected_fields is not None:
        non_null_counts.update(dict.fromkeys(expected_fields, 0))
    file_columns = {}
    total_rows = 0
    for path in files:
        try:
            frame = pd.read_csv(path)
            if frame.empty:
                raise ValueError("文件没有数据行")
        except (OSError, ValueError) as exc:
            print(f"读取失败 {path}: {exc}", file=sys.stderr)
            continue

        non_null_counts.update(frame.count().to_dict())
        file_columns[path] = set(frame.columns)
        total_rows += len(frame)

    failed = len(files) - len(file_columns)
    print(
        f"成功读取 {len(file_columns)} 个文件，失败 {failed} 个，有效数据 {total_rows} 行"
    )
    if not total_rows:
        raise ValueError("没有有效数据行，无法计算缺失率")

    for path, columns in file_columns.items():
        missing_fields = [field for field in non_null_counts if field not in columns]
        if missing_fields:
            print(f"{path.name} 缺少字段: {', '.join(missing_fields)}")

    missing = total_rows - pd.Series(non_null_counts, dtype="int64")
    result = pd.DataFrame(
        {
            "NaN_Count": missing,
            "NaN_Percentage(%)": (missing / total_rows * 100).round(4),
        }
    ).sort_values("NaN_Percentage(%)", ascending=False)
    print(result.to_string())
    if failed:
        raise ValueError(f"{failed} 个文件读取失败，以上统计仅包含成功读取的文件")
    return result


def schema_fields(name):
    if name == "daily":
        from tools.export.stock_daily import HEADER

        return HEADER
    if name == "minute":
        from tools.processing.process_stock_intraday_features import MINUTE_COLUMNS

        return ["Instrument", *MINUTE_COLUMNS.values()]
    if name == "union":  # 兼容旧命令，等同于省略 --schema。
        return None
    raise argparse.ArgumentTypeError("表头类型可选 daily 或 minute")


def main():
    parser = argparse.ArgumentParser(description="统计 CSV 的字段缺失率")
    parser.add_argument("-i", "--input_dir", required=True, help="包含 CSV 的目录")
    parser.add_argument(
        "--schema",
        type=schema_fields,
        dest="expected_fields",
        metavar="{daily,minute}",
        help="额外检查股票日线或标准分钟行情表头。省略时按输入文件出现过的字段统计",
    )
    args = parser.parse_args()
    try:
        calculate_nan_percentage(args.input_dir, args.expected_fields)
    except (OSError, ValueError) as exc:
        print(f"字段缺失率检查失败: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
