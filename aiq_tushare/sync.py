"""Fetch all pages of one request and commit them as one MySQL transaction."""
import logging

from .storage import upsert, validate_table


def fetch_partition(client, connection, name, topic, params):
    fields = topic.fields.split(",")
    keys = topic.keys.split(",")
    key_indices = [fields.index(key) for key in keys]
    seen = set()
    offset = 0
    with connection.cursor() as cursor:
        while True:
            query = dict(params)
            if topic.page_size:
                query.update(limit=topic.page_size, offset=offset)
            data = client.query(name, topic.fields, query)
            items = data["items"]
            if not items:
                if data.get("has_more"):
                    raise ValueError("Tushare 返回空页但标记了后续数据")
                break
            returned = data["fields"]
            if len(set(returned)) != len(returned):
                raise ValueError("接口返回了重复的字段名")
            missing = set(fields) - set(returned)
            if missing:
                raise ValueError("接口缺少字段: {}".format(", ".join(sorted(missing))))
            positions = [returned.index(f) for f in fields]
            rows = []
            for item in items:
                if not isinstance(item, (list, tuple)) or len(item) != len(returned):
                    raise ValueError("接口记录的值数量与字段数不符")
                values = [item[pos] for pos in positions]
                for i in key_indices:
                    if values[i] is None or values[i] == "":
                        # Full-day suspensions have no time interval. The
                        # table represents this part of its unique key as ''.
                        if fields[i] != "suspend_timing":
                            raise ValueError("记录缺少唯一键 {}".format(fields[i]))
                        values[i] = ""
                key = tuple(values[i] for i in key_indices)
                if key in seen:
                    raise ValueError("接口返回重复业务键 {}，请核对分页或表定义".format(key))
                seen.add(key)
                rows.append(tuple(values))
            upsert(cursor, topic.table, fields, keys, rows)
            offset += len(items)
            if not topic.page_size:
                if data.get("has_more"):
                    raise ValueError("接口返回被截断，请缩小查询范围")
                break
            if len(items) < topic.page_size and not data.get("has_more"):
                break
    return offset


def sync_topic(client, connection, name, topic, start, end, codes):
    validate_table(connection, topic.table, topic.fields.split(","), topic.keys.split(","))
    count = 0
    for params in topic.requests(start, end, codes):
        try:
            rows = fetch_partition(client, connection, name, topic, params)
            connection.commit()
        except Exception as exc:
            connection.rollback()
            raise RuntimeError("{} {}: {}".format(name, params, exc)) from exc
        count += rows
        logging.info("%s %s -> %s: %d 行", name, params, topic.table, rows)
    return count
