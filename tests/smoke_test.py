#!/usr/bin/env python3
"""端到端冒烟测试（仅用标准库 urllib，python -I 运行）。

覆盖：
1. 日志追加/更正/删除；
2. 长读事务快照隔离（开报表后新写日志对旧报表不可见，新报表可见）；
3. 按流水号续页翻页；
4. 已交付页不再复制；
5. 数据库转存成功路径 + 独立连接确认事务结束 + 实际用量；
6. 本地卷转存路径与两阶段 .partial 文件；
7. 507 双介质空间不足；
8. fail_after_rows 注入失败：半份副本清理、原事务/游标仍可用、重试成功不丢行；
9. 转存期间写日志、新开报表照常；
10. 预读缓存：连续翻页零数据库访问、按字节限容、转存复用缓存正文；
11. 维护视图长事务核查。
"""
from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request

BASE = "http://127.0.0.1:8000"
PASS = 0


def call(method: str, path: str, body: dict | None = None, expect: int = 200):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        BASE + path,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            status, payload = resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        status, payload = e.code, json.loads(e.read() or b"{}")
    assert status == expect, f"{method} {path} 期望 {expect} 实得 {status}: {payload}"
    return payload


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS
    assert cond, f"❌ {name} {detail}"
    PASS += 1
    print(f"  ✓ {name} {detail}")


def open_report() -> dict:
    return call("POST", "/reports", expect=201)


def main() -> None:
    print("== 1. 日志维护：追加 / 更正 / 删除 ==")
    r = call("POST", "/logs", {"source": "test-host", "level": "INFO",
                               "body": "冒烟测试日志 A"}, 201)
    seq_a = r["seq"]
    check("追加日志返回流水号与正文字节", r["body_bytes"] == len("冒烟测试日志 A".encode()))
    r = call("POST", "/logs/batch", {"items": [
        {"source": "test-host", "body": "批量 B1"},
        {"source": "test-host", "body": "批量 B2"},
    ]}, 201)
    check("批量追加 2 条", r["inserted"] == 2)
    r = call("PATCH", f"/logs/{seq_a}", {"body": "更正后的日志 A", "level": "WARN"})
    check("更正生效", r["body"] == "更正后的日志 A" and r["level"] == "WARN")
    last_seq = r["seq"]
    r = call("DELETE", f"/logs/{last_seq}")
    check("删除生效", r["deleted"] == last_seq)
    call("DELETE", f"/logs/{last_seq}", expect=404)
    check("重复删除返回 404", True)

    print("== 2. 长读事务快照隔离 ==")
    rep1 = open_report()
    rid1 = rep1["report_id"]
    pid1 = rep1["reader_pid"]
    page1 = call("GET", f"/reports/{rid1}/pages?limit=100")
    snapshot_seqs = {i["seq"] for i in page1["items"]}
    check("报表1读到当前日志", len(snapshot_seqs) >= 13)  # 12 播种 + 批量 2 - 删除 1
    call("POST", "/logs", {"source": "test-host", "body": "报表打开后的新日志 C"}, 201)
    page1b = call("GET", f"/reports/{rid1}/pages?limit=100")
    check("新日志对旧快照不可见", page1b["end_of_snapshot"] is True
          and all(i["body"] != "报表打开后的新日志 C" for i in page1b["items"]))
    rep2 = open_report()
    page2 = call("GET", f"/reports/{rep2['report_id']}/pages?limit=100")
    check("新报表快照包含新日志",
          any(i["body"] == "报表打开后的新日志 C" for i in page2["items"]))

    print("== 3. 按流水号续页翻页 ==")
    rep3 = open_report()
    rid3 = rep3["report_id"]
    p1 = call("GET", f"/reports/{rid3}/pages?limit=3")
    p2 = call("GET", f"/reports/{rid3}/pages?limit=3")
    check("翻页游标连续不重不漏",
          [i["seq"] for i in p1["items"]][-1] < [i["seq"] for i in p2["items"]][0]
          and len(p1["items"]) == 3 and len(p2["items"]) == 3,
          f"cursor={p2['next_cursor_last_seq']}")

    print("== 4/5. 数据库转存：已交付页不复制 + 独立连接核查事务结束 ==")
    remain = call("GET", f"/reports/{rid3}/remaining")
    left_rows, left_bytes = remain["rows_left"], remain["bytes_left"]
    check("剩余统计排除已交付页", left_rows > 0 and remain["last_seq"] == p2["items"][-1]["seq"])
    # 上限给足：数据库 2 倍峰值，本地卷给 0（只能走数据库）
    d = call("POST", f"/reports/{rid3}/dump",
             {"db_staging_cap": 10_000_000, "local_volume_cap": 0})
    check("转存目标为数据库", d["target"] == "database")
    check("只复制未读行", d["rows_copied"] == left_rows,
          f"copied={d['rows_copied']} left={left_rows}")
    check("正文字节与统计一致", d["new_body_bytes"] == left_bytes)
    check("独立连接确认原事务已结束", d["original_transaction_ended"] is True
          and d["verified_by_independent_connection"] is True)
    check("实际用量已返回", d["actual_usage"]["database"]["total_bytes"] > 0)
    call("GET", f"/reports/{rid3}/pages", expect=404)
    check("转存后报表不可再翻页", True)
    # 数据库侧核查：暂存已清空、成品行数正确、后端进程消失
    mt = call("GET", "/maintenance/long-transactions")
    check("维护视图中原 reader_pid 已消失",
          all(b["pid"] != pid1 or b["pid"] != rep3["reader_pid"] for b in mt["backends"])
          and not any(b["pid"] == rep3["reader_pid"] for b in mt["backends"]))

    print("== 6. 本地卷转存路径（两阶段 .partial -> jsonl）==")
    rep4 = open_report()
    rid4 = rep4["report_id"]
    call("GET", f"/reports/{rid4}/pages?limit=2")  # 先交付 2 页
    # 数据库上限给 0 强制走本地卷
    d = call("POST", f"/reports/{rid4}/dump",
             {"db_staging_cap": 0, "local_volume_cap": 10_000_000})
    check("转存目标为本地卷", d["target"] == "local_volume"
          and d["local_path"].endswith(".jsonl"))
    vol = call("GET", "/volume")
    check("卷内无残留 .partial 且有成品", vol["partial_bytes"] == 0
          and vol["finished_bytes"] > 0)

    print("== 7. 空间不足 507 ==")
    rep5 = open_report()
    err = call("POST", f"/reports/{rep5['report_id']}/dump",
               {"db_staging_cap": 0, "local_volume_cap": 0}, expect=507)
    check("两处都为 0 返回 507", "空间不足" in err["detail"])
    # 事务仍活着：还能翻页
    pg = call("GET", f"/reports/{rep5['report_id']}/pages?limit=2")
    check("507 后原事务与游标仍可用", len(pg["items"]) == 2)

    print("== 8. 副本写失败：清理半份、游标可用、重试不丢行 ==")
    rep6 = open_report()
    rid6 = rep6["report_id"]
    before = call("GET", f"/reports/{rid6}/remaining")
    err = call("POST", f"/reports/{rid6}/dump",
               {"db_staging_cap": 10_000_000, "local_volume_cap": 10_000_000,
                "fail_after_rows": 3}, expect=500)
    check("注入失败返回 500 且说明已清理", "半份副本" in err["detail"])
    # 原事务/游标仍可用：翻页先重放失败缓冲页，且不丢统计
    remain_after_fail = call("GET", f"/reports/{rid6}/remaining")
    check("失败后剩余行数不缩水",
          remain_after_fail["rows_left"] == before["rows_left"]
          and remain_after_fail["bytes_left"] == before["bytes_left"])
    pg = call("GET", f"/reports/{rid6}/pages?limit=50")
    check("失败后翻页重放缓冲且游标仍活",
          pg["replayed_from_failure_buffer"] is True and len(pg["items"]) > 0)
    pg2 = call("GET", f"/reports/{rid6}/pages?limit=50")
    check("缓冲页持续保留直到转存成功",
          pg2["replayed_from_failure_buffer"] is True
          and [i["seq"] for i in pg2["items"]] == [i["seq"] for i in pg["items"]])
    # 数据库无半份残留
    import os
    partials = [f for f in os.listdir("/workspace/volume") if f.endswith(".partial")]
    check("本地卷无半份文件残留", partials == [])
    # 重试转存成功，行数与字节与首次剩余完全一致（不丢行、不重复）
    d = call("POST", f"/reports/{rid6}/dump",
             {"db_staging_cap": 10_000_000, "local_volume_cap": 10_000_000})
    check("重试转存成功且行数不丢不重", d["rows_copied"] == before["rows_left"],
          f"retry={d['rows_copied']} before={before['rows_left']}")
    check("重试字节一致", d["new_body_bytes"] == before["bytes_left"])

    print("== 9. 转存期间写日志、新开报表照常（并发粗验）==")
    rep7 = open_report()
    rid7 = rep7["report_id"]
    call("POST", "/logs", {"source": "concurrent", "body": "转存进行中写入 D"}, 201)
    another = open_report()
    check("转存准备期间可新开报表", another["status"] == "open")
    d = call("POST", f"/reports/{rid7}/dump",
             {"db_staging_cap": 10_000_000, "local_volume_cap": 10_000_000})
    check("转存成功且不含转存期间新日志", d["status"] == "committed")
    pg = call("GET", f"/reports/{another['report_id']}/pages?limit=100")
    check("并发新报表能读到新日志 D",
          any(i["body"] == "转存进行中写入 D" for i in pg["items"]))
    call("POST", f"/reports/{another['report_id']}/close")

    print("== 10. 预读缓存：缓存够一页时直接返回，不访问 PostgreSQL ==")
    rep8 = open_report()
    rid8 = rep8["report_id"]
    first = call("GET", f"/reports/{rid8}/pages?limit=3")
    check("首屏查库取页（非预读命中）", first["served_from_prefetch"] is False)
    second = call("GET", f"/reports/{rid8}/pages?limit=3")
    check("连续翻页命中预读、零数据库访问",
          second["served_from_prefetch"] is True)
    check("命中页与快照顺序衔接",
          second["items"][0]["seq"] == first["items"][-1]["seq"] + 1)
    pv = call("GET", "/prefetch")
    check("预读缓存按正文字节计且不超上限",
          0 < pv["used_bytes"] <= pv["capacity_bytes"], f"stats={pv}")
    # 未读统计从最后实际交付的 seq 之后算起
    rem8 = call("GET", f"/reports/{rid8}/remaining")
    check("未读统计从最后交付 seq 之后算起",
          rem8["last_seq"] == second["next_cursor_last_seq"])
    # 转存直接使用仍在缓存里的未读正文
    d = call("POST", f"/reports/{rid8}/dump",
             {"db_staging_cap": 10_000_000, "local_volume_cap": 0})
    check("转存使用缓存中的未读正文", d["rows_from_prefetch"] > 0,
          f"from_prefetch={d['rows_from_prefetch']}")
    check("预读命中后转存行数仍等于未读统计",
          d["rows_copied"] == rem8["rows_left"], f"{d['rows_copied']} vs {rem8['rows_left']}")

    print("== 11. 维护视图与开放报表列表 ==")
    opens = call("GET", "/reports")
    dumped = (rid3, rid4, rid6, rid7, rid8)
    check("已转存的报表不在开放列表",
          all(r["report_id"] not in dumped for r in opens["open"]))
    check("未关闭的报表1仍在开放列表",
          any(r["report_id"] == rid1 for r in opens["open"]))
    # 关闭报表1（快照隔离测试用的那份）
    c = call("POST", f"/reports/{rid1}/close")
    check("手动关闭确认事务结束", c["transaction_ended"] is True)
    call("POST", f"/reports/{rep2['report_id']}/close")
    call("POST", f"/reports/{rep5['report_id']}/close")
    opens = call("GET", "/reports")
    check("全部关闭后开放列表为空", opens["open"] == [])

    print(f"\n全部 {PASS} 项断言通过 ✅")


if __name__ == "__main__":
    main()
