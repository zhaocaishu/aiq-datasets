# -*- coding: utf-8 -*-
import os
import argparse
import csv

from common.database import add_mysql_arguments, connect_mysql

HEADER = ["Exchange", "Date"]


class ExportCodeData(object):
    def __init__(self, args):
        self.connection = connect_mysql(args.host, args.user, args.passwd)

        with self.connection.cursor() as cursor:
            cursor.execute("SHOW TABLES")

            for table in cursor:
                print(table)

    def export_data(self, save_dir):
        """导出数据到文件
        Args:
            save_dir: 导出到目录
        """
        # 创建目录
        if not os.path.exists(save_dir):
            os.makedirs(save_dir)

        # 从数据库导出数据
        with self.connection.cursor() as cursor:
            # 查询数据
            query = (
                "SELECT DISTINCT exchange, date_format(cal_date, '%Y-%m-%d') "
                "FROM ts_basic_trade_cal WHERE is_open=1"
            )

            print(query)

            cursor.execute(query)

            with open("%s/trade_days.csv" % save_dir, "w", newline="") as csvfile:
                writer = csv.writer(
                    csvfile, delimiter=",", quotechar="|", quoting=csv.QUOTE_MINIMAL
                )
                writer.writerow(HEADER)

                for row in cursor:
                    list_row = list(row)
                    exchange = list_row[0]
                    trade_date = list_row[1]
                    writer.writerow([exchange, trade_date])

    def close(self):
        """关闭数据库连接"""
        self.connection.close()


if __name__ == "__main__":
    """主程序，解析参数，并执行相关的命令"""
    parser = argparse.ArgumentParser(description="获取全部交易日期")
    parser.add_argument(
        "--save_dir", required=True, type=str, help="Directory of the files"
    )
    add_mysql_arguments(parser)

    args = parser.parse_args()

    # 解析命令行中的参数，得到全部交易日期
    print("Begin export data, save_dir: %s" % args.save_dir)

    export = ExportCodeData(args)
    try:
        export.export_data(os.path.join(args.save_dir, "calendars"))
    finally:
        export.close()  # 确保连接被关闭

    print("End export data")
