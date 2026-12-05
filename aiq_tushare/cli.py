"""Command-line entry point for initializing and updating Tushare tables."""
import argparse
import logging
import os
import sys
from datetime import datetime

from .market import TOPICS
from .storage import install_table, validate_table
from .sync import sync_topic


def parse_date(value):
    if len(value) == 8 and value.isdigit():
        try:
            return datetime.strptime(value, '%Y%m%d').date()
        except ValueError:
            pass
    raise argparse.ArgumentTypeError('日期应为有效的 YYYYMMDD，例如 20250102')


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError('应为正整数')
    return number


def parser():
    arg = argparse.ArgumentParser(prog='aiq-tushare', description='从 Tushare Pro 同步数据到 MySQL')
    commands = arg.add_subparsers(dest='command')
    commands.add_parser('list', help='查看任务、目标表和日期要求')
    init = commands.add_parser('init', help='建立指定任务的表，并检查已有表的字段和唯一键')
    sync = commands.add_parser('sync', help='按输入顺序采集指定任务')
    for command in (init, sync):
        command.add_argument('topics', nargs='+', metavar='TOPIC', help='使用 list 查看任务名，all 表示全部')
    sync.add_argument('--start', type=parse_date, metavar='YYYYMMDD', help='起始日期（含）')
    sync.add_argument('--end', type=parse_date, metavar='YYYYMMDD', help='结束日期（含），默认同起始日期')
    sync.add_argument('--codes', nargs='+', metavar='TS_CODE', help='限定股票代码，如 000001.SZ')
    sync.add_argument('--requests-per-minute', type=positive_int, default=60, help='每分钟最多请求次数，默认 60')
    return arg


def required_env(name):
    value = os.environ.get(name)
    if not value:
        raise ValueError('请设置环境变量 ' + name)
    return value


def connect_database():
    import mysql.connector

    config = {
        'host': required_env('AIQ_MYSQL_HOST'),
        'port': int(os.environ.get('AIQ_MYSQL_PORT', '3306')),
        'database': os.environ.get('AIQ_MYSQL_DATABASE', 'stock_info'),
        'user': required_env('AIQ_MYSQL_USER'),
        'password': required_env('AIQ_MYSQL_PASSWORD'),
        'charset': 'utf8mb4',
        'autocommit': False,
        'connection_timeout': 15,
    }
    ca = os.environ.get('AIQ_MYSQL_SSL_CA')
    if ca:
        config.update(ssl_ca=ca, ssl_verify_cert=True, ssl_verify_identity=True)
    return mysql.connector.connect(**config)


def main(argv=None):
    arg = parser()
    args = arg.parse_args(argv)
    if not args.command:
        arg.print_help()
        return 2
    if args.command == 'list':
        print('任务\t目标表\tsync 需要日期')
        for name, topic in TOPICS.items():
            print('{}\t{}\t{}'.format(name, topic.table, '是' if topic.dated else '否'))
        return 0

    topics = list(TOPICS) if args.topics == ['all'] else list(dict.fromkeys(args.topics))
    unknown = [name for name in topics if name not in TOPICS]
    if unknown:
        arg.error('未知任务 {}，请使用 list 查看'.format(', '.join(unknown)))
    if args.command == 'sync':
        if args.end and (not args.start or args.start > args.end):
            arg.error('--end 需与 --start 同用，且结束日期不能早于起始日期')
        dated = [name for name in topics if TOPICS[name].dated]
        if dated and not args.start:
            arg.error('{} 需要 --start YYYYMMDD'.format(', '.join(dated)))
        if args.codes and 'trade_cal' in topics:
            arg.error('trade_cal 按交易所采集，请单独运行或移除 --codes')
        codes = list(dict.fromkeys(args.codes or []))

    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    client = connection = None
    try:
        if args.command == 'sync':
            from .client import ProClient

            client = ProClient(required_env('TUSHARE_TOKEN'), args.requests_per_minute)
        connection = connect_database()
        for name in topics:
            topic = TOPICS[name]
            if args.command == 'init':
                install_table(connection, topic.table)
                validate_table(connection, topic.table, topic.fields.split(','), topic.keys.split(','))
                print('表已就绪 {}'.format(topic.table), flush=True)
            else:
                count = sync_topic(client, connection, name, topic, args.start, args.end or args.start, codes)
                print('{} 完成，处理 {} 行'.format(name, count), flush=True)
        return 0
    except Exception as exc:
        if connection is not None:
            connection.rollback()
        print('采集命令失败: {}'.format(exc), file=sys.stderr)
        return 1
    finally:
        if connection is not None:
            connection.close()
        if client is not None:
            client.close()
