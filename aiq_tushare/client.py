"""Tushare Pro's HTTPS JSON API, with bounded retries and request pacing."""
import logging
import time

import requests


class ProClient:
    def __init__(self, token, requests_per_minute):
        self.token = token
        self.pause = 60.0 / requests_per_minute
        self.last_request = None
        self.session = requests.Session()

    def close(self):
        self.session.close()

    def query(self, name, fields, params):
        body = {"api_name": name, "token": self.token, "params": params, "fields": fields}
        for attempt in range(3):
            if self.last_request is not None:
                time.sleep(max(0, self.pause - (time.monotonic() - self.last_request)))
            self.last_request = time.monotonic()
            try:
                response = self.session.post("https://api.tushare.pro", json=body,
                                             timeout=(10, 60), allow_redirects=False)
                if response.status_code == 429 or 500 <= response.status_code < 600:
                    raise requests.ConnectionError("HTTP {}".format(response.status_code))
                response.raise_for_status()
            except (requests.Timeout, requests.ConnectionError) as exc:
                if attempt == 2:
                    raise
                logging.warning("%s 请求暂时失败，将重试 (%s)", name, exc)
                time.sleep(2 ** (attempt + 1))
                continue
            result = response.json()
            if result.get("code") != 0:
                message = str(result.get("msg", "未知错误")).replace(self.token, "***")
                raise RuntimeError("{}: {}".format(name, message))
            data = result.get("data")
            if not isinstance(data, dict) or not all(
                isinstance(data.get(key), list) for key in ("fields", "items")
            ):
                raise ValueError("{} 返回的数据格式不完整".format(name))
            return data
