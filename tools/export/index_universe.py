# -*- coding: utf-8 -*-
import argparse
import csv
import os
import tempfile

from common.database import add_mysql_arguments, connect_mysql

HEADER = ["Instrument", "Date"]

SELECT_UNIVERSE = """
    SELECT DISTINCT ts_code, DATE_FORMAT(trade_date, '%Y-%m-%d') AS csv_date
    FROM ts_idx_index_cons
    WHERE index_code = %s
    ORDER BY csv_date, ts_code
"""


class ExportCodeData(object):
    def __init__(self, args):
        self.connection = connect_mysql(args.host, args.user, args.passwd)

    def export_data(self, save_dir, index_name):
        """导出数据到文件
        Args:
            save_dir: 导出到目录
            index_name: 指数名称
        """
        os.makedirs(save_dir, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=save_dir) as temp_dir:
            temp_path = os.path.join(temp_dir, "universe.csv")
            try:
                with self.connection.cursor() as cursor:
                    cursor.execute(SELECT_UNIVERSE, (index_name,))
                    with open(temp_path, "w", newline="", encoding="utf-8") as csvfile:
                        writer = csv.writer(csvfile, quotechar="|")
                        writer.writerow(HEADER)
                        writer.writerows(cursor)
            finally:
                self.connection.rollback()
            os.replace(temp_path, os.path.join(save_dir, f"{index_name}.csv"))

    def close(self):
        """关闭数据库连接"""
        self.connection.close()


if __name__ == "__main__":
    """主程序，解析参数，并执行相关的命令"""
    parser = argparse.ArgumentParser(description="获取指数里的每支股票")
    parser.add_argument(
        "--save_dir", required=True, type=str, help="Directory of the files"
    )
    parser.add_argument("--index_name", required=True, help="指数代码，例如 000906.SH")
    add_mysql_arguments(parser)

    args = parser.parse_args()

    # 解析命令行中的参数
    print(
        "Begin export data, save_dir: %s, index_name: %s"
        % (args.save_dir, args.index_name)
    )

    export = ExportCodeData(args)
    try:
        export.export_data(os.path.join(args.save_dir, "universes"), args.index_name)
    finally:
        export.close()  # 确保连接被关闭

    print("End export data")
