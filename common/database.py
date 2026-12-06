"""MySQL connection settings shared by the collector and CSV exporters."""
import os


def add_mysql_arguments(parser):
    user = os.getenv('AIQ_MYSQL_USER')
    password = os.getenv('AIQ_MYSQL_PASSWORD')
    parser.add_argument('--host', default=os.getenv('AIQ_MYSQL_HOST') or '127.0.0.1',
                        help='MySQL 主机，默认读取 AIQ_MYSQL_HOST')
    parser.add_argument('--user', '-user', default=user, required=not user,
                        help='MySQL 用户名，默认读取 AIQ_MYSQL_USER')
    parser.add_argument('--passwd', default=password, required=not password,
                        help='MySQL 密码，默认读取 AIQ_MYSQL_PASSWORD')


def connect_mysql(host, user, password):
    import mysql.connector

    config = {
        'host': host,
        'port': int(os.environ.get('AIQ_MYSQL_PORT', '3306')),
        'database': os.environ.get('AIQ_MYSQL_DATABASE', 'stock_info'),
        'user': user,
        'password': password,
        'charset': 'utf8mb4',
        'autocommit': False,
        'connection_timeout': 15,
    }
    ca = os.environ.get('AIQ_MYSQL_SSL_CA')
    if ca:
        config.update(ssl_ca=ca, ssl_verify_cert=True, ssl_verify_identity=True)
    return mysql.connector.connect(**config)
