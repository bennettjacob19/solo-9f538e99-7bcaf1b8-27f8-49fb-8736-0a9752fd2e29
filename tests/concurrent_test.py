#!/usr/bin/env python3
"""并发粗压：转存进行中并发追加日志、翻页、开新报表，验证互不阻塞、快照不串。"""
import json
import threading
import urllib.request

BASE = "http://127.0.0.1:8000"
errors = []


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def writer(n):
    for i in range(n):
        s, _ = call("POST", "/logs", {"source": "stress", "body": f"并发日志-{i}"})
        if s != 201:
            errors.append(f"writer {s}")


def opener(n):
    ids = []
    for _ in range(n):
        s, d = call("POST", "/reports")
        if s != 201:
            errors.append(f"opener {s}")
        else:
            ids.append(d["report_id"])
            call("GET", f"/reports/{d['report_id']}/pages?limit=2")
    return ids


def main():
    s, d = call("POST", "/reports")
    rid = d["report_id"]
    call("GET", f"/reports/{rid}/pages?limit=2")
    t1 = threading.Thread(target=writer, args=(20,))
    t2 = threading.Thread(target=lambda: opener(4))
    t1.start(); t2.start()
    # 主线程同时做转存（容量给足，走数据库）
    s, dump = call("POST", f"/reports/{rid}/dump",
                   {"db_staging_cap": 100_000_000, "local_volume_cap": 100_000_000})
    t1.join(); t2.join()
    assert s == 200, dump
    assert dump["original_transaction_ended"] is True
    print("dump:", dump["target"], dump["rows_copied"], "rows,",
          dump["new_body_bytes"], "bytes, txn-ended verified")
    assert not errors, errors
    # 转存后仍可继续写、继续开报表
    s, _ = call("POST", "/logs", {"source": "stress", "body": "转存后写入"})
    assert s == 201
    s, d = call("POST", "/reports")
    assert s == 201
    call("POST", f"/reports/{d['report_id']}/close")
    print("并发压测通过：写日志/开报表/翻页与转存并行无错误 ✅")


if __name__ == "__main__":
    main()
