import argparse
from os.path import basename
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine


# 配置常量
DB_URI = "mysql+pymysql://zcs:2025zcsdaydayup@146.56.231.251/stock_info"


def export_table_to_file(table_name: str, db_uri: str, output_file: str) -> None:
    """将整张表导出到 CSV 或 XLSX，无后缀的文件名默认补 .csv。"""
    path = Path(output_file)
    if basename(output_file) in ("", ".", "..") or path.is_dir():
        raise ValueError("--export_file 需要包含文件名，例如 ./data/reference/stock_list.csv")
    if not path.suffix:
        path = path.with_suffix(".csv")
    suffix = path.suffix.lower()
    if suffix not in (".csv", ".xlsx"):
        raise ValueError(f"不支持输出后缀 {path.suffix}，可使用 .csv 或 .xlsx")
    if not path.parent.is_dir():
        raise ValueError(f"输出目录不存在：{path.parent}")

    engine = create_engine(db_uri)
    try:
        df = pd.read_sql_table(table_name, con=engine)
    finally:
        engine.dispose()

    if suffix == ".csv":
        df.to_csv(path, index=False)
    else:
        df.to_excel(path, index=False, engine="openpyxl")
    print(f"已导出到 {path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="导出数据库表数据到本地文件")
    parser.add_argument(
        "--table_name",
        required=True,
        type=str,
        help="输出的表名",
    )
    parser.add_argument(
        "--export_file",
        required=True,
        type=str,
        help="输出文件路径，支持 .csv 和 .xlsx，省略后缀时补 .csv",
    )
    args = parser.parse_args()

    try:
        export_table_to_file(args.table_name, DB_URI, args.export_file)
    except ValueError as exc:
        parser.exit(1, f"导出失败：{exc}\n")
