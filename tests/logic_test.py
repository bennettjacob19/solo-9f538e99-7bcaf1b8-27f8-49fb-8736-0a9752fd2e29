"""无 PostgreSQL 的逻辑级自测：用假连接驱动真实的 reports/prefetch 代码。

重点验证（真实 DB 不易观察的边界）：
1. 缓存够一页时翻页不访问 PostgreSQL，续页登记也不落库；
2. 查库时顺带预读下一页，最多多取 64 条；
3. 预读按 UTF-8 正文字节总量限容；额度只够一份时，后取页报表仍能预读；
4. 被挤掉的报表按原快照从最后实际交付的 seq 之后续页，不重扫已交付日志；
5. 未读统计与两种转存都从最后实际交付的 seq 之后算起；转存直接用缓存正文；
6. 副本写失败后回到发起前位置，重放不推进游标，重试从那里开始、不丢不重。

运行：python3 -I tests/logic_test.py
"""
from __future__ import annotations

import sys
import types
import uuid

# ---- 安装 psycopg / psycopg.rows 的纯 Python 占位（应用只 import，不真连库）----
psycopg = types.ModuleType("psycopg")
psycopg.Connection = object
psycopg.Error = type("Error", (Exception,), {})
rows = types.ModuleType("psycopg.rows")
rows.dict_row = object
psycopg.rows = rows
sys.modules.setdefault("psycopg", psycopg)
sys.modules.setdefault("psycopg.rows", rows)


class StubConn:
    """最少限度的连接/游标模拟：按 seq > after 顺序返回，记录 SQL 次数。"""

    def __init__(self, rows: list[dict], counter: dict) -> None:
        self.rows = list(rows)
        self.counter = counter
        self.row_factory = None
        self.position = 0

    def execute(self, sql: str, params=None):
        sql_upper = sql.strip().upper()
        if sql_upper.startswith("DECLARE"):
            self.counter["declare"] = self.counter.get("declare", 0) + 1
            # 解析 WHERE seq > N 作为游标起点
            after = int(sql.rsplit("seq >", 1)[1].split()[0])
            self.position = sum(1 for r in self.rows if r["seq"] <= after)
            return _Cursor([])
        if sql_upper.startswith("CLOSE"):
            return _Cursor([])
        if sql_upper.startswith("FETCH FORWARD"):
            self.counter["fetch"] = self.counter.get("fetch", 0) + 1
            n = int(sql.split()[2])
            out = self.rows[self.position:self.position + n]
            self.position += len(out)
            return _Cursor(out)
        if "COUNT(*)" in sql_upper:
            self.counter["count"] = self.counter.get("count", 0) + 1
            after = params[0]
            left = [r for r in self.rows if r["seq"] > after]
            return _Cursor([{
                "rows_left": len(left),
                "bytes_left": sum(r["body_bytes"] for r in left),
            }])
        return _Cursor([])

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        pass


class _Cursor:
    def __init__(self, items):
        self.items = items

    def fetchall(self):
        return self.items

    def fetchone(self):
        return self.items[0] if self.items else None


class StubPool:
    def __init__(self, counter: dict) -> None:
        self.counter = counter

    class _CM:
        def __init__(self, counter):
            self.counter = counter

        def __enter__(self):
            self.counter["pool"] = self.counter.get("pool", 0) + 1
            return self

        def __exit__(self, *a):
            return False

        def execute(self, *a, **k):
            return _Cursor([])

        def commit(self):
            pass

    def connection(self):
        return self._CM(self.counter)


# ---- 安装应用模块（手动构造，避免真实 import db/psycopg_pool）----
import importlib.util
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "app"))


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, ROOT / "app" / filename)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


# 伪造包上下文，让 `from . import db` 等可用
pkg = types.ModuleType("apppkg")
pkg.__path__ = [str(ROOT / "app")]
sys.modules["apppkg"] = pkg

config = load("apppkg.config", "config.py")
counter: dict = {}
db = types.ModuleType("apppkg.db")
db.pool = StubPool(counter)
db.connect = lambda *a, **k: StubConn([], counter)
sys.modules["apppkg.db"] = db
setattr(pkg, "db", db)

prefetch = load("apppkg.prefetch", "prefetch.py")
setattr(pkg, "prefetch", prefetch)
reports = load("apppkg.reports", "reports.py")
setattr(pkg, "reports", reports)

PASS = 0


def check(name, cond, detail=""):
    global PASS
    assert cond, f"FAIL {name} {detail}"
    PASS += 1
    print(f"  ok {name} {detail}")


def make_rows(bodies: list[str], start: int = 1) -> list[dict]:
    out = []
    for i, body in enumerate(bodies):
        out.append({
            "seq": start + i,
            "source": "s",
            "level": "INFO",
            "body": body,
            "body_bytes": len(body.encode("utf-8")),
            "created_at": None,
        })
    return out


def new_session(rows, last_seq=0):
    conn = StubConn(rows, counter)
    session = reports.ReportSession(
        report_id=uuid.uuid4(),
        conn=conn,
        cursor_name="rpt_test",
        lock=reports.threading.RLock(),
        reader_pid=1,
        xact_id=1,
        last_seq=last_seq,
    )
    return session


def fresh_cache(capacity):
    prefetch.prefetch_cache = prefetch.PrefetchCache(capacity)
    reports.prefetch_cache = prefetch.prefetch_cache
    return prefetch.prefetch_cache


def run() -> None:
    # ---------------------------------------------------------------- 1 & 2
    print("== 1/2. 查库时顺带预读 + 缓存命中零 DB 访问 ==")
    cache = fresh_cache(10_000_000)
    rows = make_rows([f"正文{i}" for i in range(20)])
    s = new_session(rows)
    counter.clear()
    page1, replayed, from_cache = reports.fetch_page(s, 5)
    check("首屏查库取 5 行", len(page1) == 5 and not from_cache)
    check("顺带预读下一页", cache.stats()["entries"] == 1
          and cache.stats()["entry_details"][0]["rows"] == 5)
    check("预读衔接页尾 seq", cache.stats()["entry_details"][0]["start_after"] == page1[-1]["seq"])
    before_fetch = counter.get("fetch", 0)
    before_pool = counter.get("pool", 0)
    page2, _, from_cache = reports.fetch_page(s, 5)
    check("缓存够一页时直接返回", from_cache and [r["seq"] for r in page2] == list(range(6, 11)))
    check("命中路径零 FETCH", counter.get("fetch", 0) == before_fetch)
    check("命中路径零连接池访问（含续页登记）", counter.get("pool", 0) == before_pool)

    # ---------------------------------------------------------------- 3
    print("== 3. 预读上限：最多多取 64 条，按正文字节限容 ==")
    big = make_rows(["x" * 100 for _ in range(200)])
    cache = fresh_cache(10_000_000)
    s = new_session(big)
    reports.fetch_page(s, 100)
    details = cache.stats()["entry_details"][0]
    check("预读最多 64 条", details["rows"] == 64, f"rows={details['rows']}")
    # 单条正文 100 字节；容量只够放一份 ~1 页
    cache = fresh_cache(500)
    s = new_session(big)
    reports.fetch_page(s, 5)  # 预读 5 条 = 500 字节，刚好
    check("单份恰好放下", cache.stats()["entries"] == 1
          and cache.stats()["used_bytes"] == 500)
    # 另开报表再取页：挤掉前一份，自己的预读仍能放下
    s2 = new_session(big)
    reports.fetch_page(s2, 5)
    stats = cache.stats()
    check("额度只够一份时后取页报表仍能预读",
          stats["entries"] == 1
          and stats["entry_details"][0]["report_id"] == str(s2.report_id)
          and stats["evictions"] >= 1,
          f"{stats['entry_details']}")
    check("总量不超上限", stats["used_bytes"] <= stats["capacity_bytes"])

    # ---------------------------------------------------------------- 4
    print("== 4. 被挤掉的报表按原快照从最后交付 seq 之后续页，不重扫 ==")
    cache = fresh_cache(500)
    s1 = new_session(big)
    reports.fetch_page(s1, 5)       # 交付 seq 1-5，预读 6-10（随后被挤掉）
    delivered = s1.last_seq
    s2 = new_session(big)
    reports.fetch_page(s2, 5)       # 挤掉 s1 的预读
    check("s1 预读已被挤掉", cache.stats()["entry_details"][0]["report_id"] == str(s2.report_id))
    counter.clear()
    page, _, from_cache = reports.fetch_page(s1, 5)
    check("挤掉后仍能续页", [r["seq"] for r in page] == list(range(6, 11)),
          f"got={[r['seq'] for r in page]}")
    check("续页从最后交付 seq 之后起，不重扫已交付",
          page[0]["seq"] == delivered + 1)
    check("挤掉后续页需要查库（合理）", not from_cache and counter.get("fetch", 0) >= 1)

    # ---------------------------------------------------------------- 5
    print("== 5. 未读统计 / 转存从最后实际交付 seq 之后算起，写副本用缓存正文 ==")
    cache = fresh_cache(10_000_000)
    data = make_rows([f"行{i}" for i in range(12)])
    s = new_session(data)
    p1, _, _ = reports.fetch_page(s, 4)       # 交付 1-4，预读 5-8
    rem = reports.estimate_remaining(s)
    check("未读统计以 last_seq 为准（预读不算已读）", rem["rows_left"] == 8,
          f"left={rem['rows_left']}")
    check("未读字节以 last_seq 为准",
          rem["bytes_left"] == sum(r["body_bytes"] for r in data[4:]))
    cache_before = cache.stats()["entries"]
    collected = []
    drained = reports.drain(s, 3, lambda page: collected.extend(page))
    check("转存消费正好是未读部分", [r["seq"] for r in collected] == list(range(5, 13)))
    check("写副本时直接用了缓存正文", drained["rows_from_prefetch"] == 4,
          f"from_cache={drained['rows_from_prefetch']} (cache entries before={cache_before})")
    check("转存后 last_seq 到快照末尾", s.last_seq == 12)

    # ---------------------------------------------------------------- 6
    print("== 6. 写失败后回到发起前位置，重放不推进，重试从那里开始 ==")
    cache = fresh_cache(10_000_000)
    s = new_session(data)
    reports.fetch_page(s, 2)                  # 交付 1-2，预读 3-4
    origin = s.last_seq
    before = reports.estimate_remaining(s)

    def boom(page):
        raise IOError("模拟副本写失败")

    try:
        reports.drain(s, 3, boom)
    except IOError:
        pass
    check("失败后回到发起前位置", s.last_seq == origin, f"{s.last_seq} != {origin}")
    after_fail = reports.estimate_remaining(s)
    check("失败后未读统计不缩水",
          after_fail["rows_left"] == before["rows_left"]
          and after_fail["bytes_left"] == before["bytes_left"])
    replay, replayed, _ = reports.fetch_page(s, 5)
    check("翻页重放失败缓冲且不推进游标",
          replayed and s.last_seq == origin and len(replay) > 0)
    replay2, replayed2, _ = reports.fetch_page(s, 5)
    check("重放持续保留直到成功转存",
          replayed2 and [r["seq"] for r in replay2] == [r["seq"] for r in replay])
    got = []
    retry = reports.drain(s, 3, lambda page: got.extend(page))
    check("重试从发起前位置开始，行数与原未读一致",
          len(got) == before["rows_left"] and retry["rows_drained"] == before["rows_left"],
          f"got={len(got)} before={before['rows_left']}")
    check("重试字节一致", retry["bytes_drained"] == before["bytes_left"])
    check("重试不重复不丢行", [r["seq"] for r in got] == [r["seq"] for r in data[origin:]])
    check("成功后缓冲清空", s.pending_page is None)

    print(f"\n逻辑级自测全部 {PASS} 项通过 OK")


if __name__ == "__main__":
    run()
