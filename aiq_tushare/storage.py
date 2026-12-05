"""Install the bundled DDL and check the key that makes upserts idempotent."""
import re
from pathlib import Path

SQL_DIR = Path(__file__).with_name("sql")


def quote(name):
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", name):
        raise ValueError("无效的表名或列名: {}".format(name))
    return "`{}`".format(name)


def install_table(connection, table):
    quote(table)
    ddl = (SQL_DIR / (table + ".sql")).read_text(encoding="utf-8")
    with connection.cursor() as cursor:
        cursor.execute(ddl)


def validate_table(connection, table, fields, keys):
    expected = set(keys)
    with connection.cursor() as cursor:
        cursor.execute("SELECT ENGINE FROM information_schema.TABLES "
                       "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = %s", (table,))
        engine = cursor.fetchone()
        if not engine:
            raise ValueError("{} 不存在，请先运行 init".format(table))
        if engine[0] != "InnoDB":
            raise ValueError("{} 需要 InnoDB 才能回滚未完成的写入".format(table))
        cursor.execute("SHOW COLUMNS FROM " + quote(table))
        metadata = cursor.fetchall()
        available = {row[0] for row in metadata}
        generated_ids = {row[0] for row in metadata if len(row) > 5 and 'auto_increment' in row[5]}
        if not set(fields) <= available:
            raise ValueError("{} 缺少字段 {}".format(table, ", ".join(sorted(set(fields) - available))))
        cursor.execute("SHOW INDEX FROM " + quote(table))
        indexes = {}
        for row in cursor.fetchall():
            if row[1] == 0:
                if len(row) > 7 and row[7] is not None:
                    raise ValueError("{} 的前缀唯一索引可能合并不同记录".format(table))
                indexes.setdefault(row[2], set()).add(row[4])
    # An omitted auto-increment key is assigned by MySQL. Other unique keys
    # must include the whole business key to avoid updating an unrelated row.
    implicit_ids = generated_ids - set(fields)
    safe = all(expected <= cols or cols & implicit_ids for cols in indexes.values())
    if expected not in indexes.values() or not safe:
        raise ValueError("{} 的唯一键与采集定义 ({}) 不匹配，请核对已有表结构".format(table, ", ".join(keys)))


def upsert(cursor, table, fields, keys, rows):
    updates = [c for c in fields if c not in keys] or keys[:1]
    sql = "INSERT INTO {} ({}) VALUES ({}) ON DUPLICATE KEY UPDATE {}".format(
        quote(table), ", ".join(map(quote, fields)), ", ".join(["%s"] * len(fields)),
        ", ".join("{0}=VALUES({0})".format(quote(col)) for col in updates),
    )
    for i in range(0, len(rows), 500):
        cursor.executemany(sql, rows[i:i + 500])
