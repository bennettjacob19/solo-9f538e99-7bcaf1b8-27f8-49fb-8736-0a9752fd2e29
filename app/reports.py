"""报表会话：每份报表 = 一条 REPEATABLE READ 长读事务 + 一个只进服务端游标。

设计要点
--------
* 长事务连接独立创建、不进连接池，整个报表生命周期保持打开；
* 快照在事务第一条查询时固定，转存期间新写入的日志对它不可见；
* 游标声明为 NO SCROLL，只能按流水号向前翻页（续页游标），不能回退；
* 已交付页通过 report.last_seq 记录，转存只处理游标中尚未交付的部分；
* 每个会话自带锁，翻页与转存串行化；另用一把全局锁保护会话注册表。
"""
from __future__ import annotations

import threading
import uuid
from dataclasses import dataclass
from typing import Any, Callable

import psycopg
from psycopg.rows import dict_row

from . import db

# 游标名只允许安全字符
_CURSOR_SQL = (
    "DECLARE {name} NO SCROLL CURSOR FOR "
    "SELECT seq, source, level, body, body_bytes, created_at "
    "FROM deploy_log ORDER BY seq FOR READ ONLY"
)


class ReportClosedError(RuntimeError):
    pass


@dataclass
class ReportSession:
    report_id: uuid.UUID
    conn: psycopg.Connection
    cursor_name: str
    lock: threading.RLock
    reader_pid: int
    xact_id: int
    last_seq: int = 0
    closed: bool = False
    archived_dump_id: uuid.UUID | None = None
    # 副本写失败时，游标已越过但尚未落盘的那一页先缓存于此，
    # 下次转存优先补写，保证不因失败丢行。
    pending_page: list[dict[str, Any]] | None = None


class ReportRegistry:
    def __init__(self) -> None:
        self._guard = threading.RLock()
        self._sessions: dict[uuid.UUID, ReportSession] = {}

    def open(self) -> ReportSession:
        report_id = uuid.uuid4()
        # 独立连接承载长读事务，不占用连接池
        conn = db.connect()
        conn.row_factory = dict_row
        try:
            # 固定打开时刻的快照；READ ONLY 让事务语义更明确
            conn.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            row = conn.execute(
                "SELECT pg_backend_pid() AS pid, txid_current() AS xid"
            ).fetchone()
            reader_pid, xact_id = int(row["pid"]), int(row["xid"])
            cursor_name = f"rpt_{report_id.hex}"
            conn.execute(_CURSOR_SQL.format(name=cursor_name))
            session = ReportSession(
                report_id=report_id,
                conn=conn,
                cursor_name=cursor_name,
                lock=threading.RLock(),
                reader_pid=reader_pid,
                xact_id=xact_id,
            )
            with db.pool.connection() as wconn:
                wconn.execute(
                    "INSERT INTO report(report_id, status, reader_pid, snapshot_xmin) "
                    "VALUES (%s,'open',%s,%s)",
                    (report_id, reader_pid, xact_id),
                )
                wconn.commit()
        except Exception:
            conn.close()
            raise
        with self._guard:
            self._sessions[report_id] = session
        return session

    def get(self, report_id: uuid.UUID) -> ReportSession:
        with self._guard:
            session = self._sessions.get(report_id)
        if session is None or session.closed:
            raise ReportClosedError(f"报表 {report_id} 不存在或已关闭")
        return session

    def get_if_open(self, report_id: uuid.UUID) -> ReportSession | None:
        with self._guard:
            session = self._sessions.get(report_id)
        if session is not None and not session.closed:
            return session
        return None

    def remove(self, session: ReportSession) -> None:
        with self._guard:
            self._sessions.pop(session.report_id, None)

    def list_open(self) -> list[dict[str, Any]]:
        with self._guard:
            sessions = list(self._sessions.values())
        out = []
        for s in sessions:
            out.append(
                {
                    "report_id": str(s.report_id),
                    "reader_pid": s.reader_pid,
                    "snapshot_xact_id": s.xact_id,
                    "last_seq": s.last_seq,
                    "closed": s.closed,
                }
            )
        return out


registry = ReportRegistry()


# ---------------------------------------------------------------- 游标操作

def fetch_page(session: ReportSession, limit: int) -> tuple[list[dict[str, Any]], bool]:
    """按续页游标取下一页，并登记已交付的最后流水号。

    若上次转存失败留下了 pending_page（游标已越过但未落成副本的一页），
    把它原样重放给值班员并保留缓冲（at-least-once），不推进 last_seq、
    不清空——只有成功的转存 drain 才能清它，保证失败后一行都不会丢。
    返回 (rows, replayed_from_failure_buffer)。
    """
    with session.lock:
        if session.closed:
            raise ReportClosedError("报表已关闭")
        if session.pending_page:
            return list(session.pending_page), True
        rows = session.conn.execute(
            f"FETCH FORWARD {int(limit)} FROM {session.cursor_name}"
        ).fetchall()
        rows = [dict(r) for r in rows]
        if rows:
            session.last_seq = int(rows[-1]["seq"])
            with db.pool.connection() as wconn:
                wconn.execute(
                    "UPDATE report SET last_seq=%s WHERE report_id=%s",
                    (session.last_seq, session.report_id),
                )
                wconn.commit()
        return rows, False


def estimate_remaining(session: ReportSession) -> dict[str, int]:
    """在快照内统计游标尚未交付的行数与正文字节（MOVE 后立即回滚位置不可行，
    因此用快照可见集合减去 last_seq 计算，结果与游标剩余一致）。"""
    with session.lock:
        if session.closed:
            raise ReportClosedError("报表已关闭")
        row = session.conn.execute(
            "SELECT count(*) AS rows_left, "
            "coalesce(sum(octet_length(body)),0) AS bytes_left "
            "FROM deploy_log WHERE seq > %s",
            (session.last_seq,),
        ).fetchone()
        return {"rows_left": int(row["rows_left"]), "bytes_left": int(row["bytes_left"])}


def drain(
    session: ReportSession,
    batch_size: int,
    consume: Callable[[list[dict[str, Any]]], None],
    fail_after_rows: int | None = None,
) -> dict[str, int]:
    """凭原续页游标读完当时快照中未读的全部内容，分批交给 consume 回调。

    失败语义（满足“副本写失败 → 清掉半份副本，原事务和游标仍可用”）：
    * consume 抛错时本函数原样向上抛，不更新 last_seq；
    * 出错那一页已被游标 FETCH 出来，缓存到 session.pending_page，
      下次 drain / fetch_page 先补它，保证一行不丢；
    * 调用方负责回滚/删除半份副本，长事务连接与游标全程不动。

    fail_after_rows 不为 None 时，累计交付达到该值即抛错，用于演练失败路径。
    """
    delivered = 0
    total_bytes = 0
    with session.lock:
        if session.closed:
            raise ReportClosedError("报表已关闭")

        def _handle(page: list[dict[str, Any]]) -> None:
            nonlocal delivered, total_bytes
            consume(page)  # 回调抛错：外层捕获并缓存该页
            delivered += len(page)
            total_bytes += sum(int(r["body_bytes"]) for r in page)
            session.last_seq = int(page[-1]["seq"])

        def _fail(page: list[dict[str, Any]], message: str) -> None:
            # 失败页游标已越过：缓存重放，并把 last_seq 退回该页之前，
            # 使 estimate_remaining 仍把这页算作未读，重试一行不丢。
            session.pending_page = page
            session.last_seq = int(page[0]["seq"]) - 1
            raise RuntimeError(message)

        # 1. 先补写上次失败缓存的页（成功后才清缓冲、才推进 last_seq）
        if session.pending_page:
            page = session.pending_page
            prev_seq = session.last_seq
            try:
                _handle(page)
            except Exception:
                session.last_seq = prev_seq
                raise
            session.pending_page = None
            if fail_after_rows is not None and delivered >= fail_after_rows:
                _fail(page, f"注入故障：补写 {delivered} 行后模拟副本写入失败")

        # 2. 继续从原游标向后读
        while True:
            rows = session.conn.execute(
                f"FETCH FORWARD {int(batch_size)} FROM {session.cursor_name}"
            ).fetchall()
            if not rows:
                break
            page = [dict(r) for r in rows]
            prev_seq = session.last_seq
            try:
                _handle(page)
            except Exception:
                # 副本写失败：游标位置已越过该页，缓存起来保持可重试
                session.last_seq = prev_seq
                session.pending_page = page
                raise
            if fail_after_rows is not None and delivered >= fail_after_rows:
                _fail(page, f"注入故障：已写 {delivered} 行后模拟副本写入失败")
    return {"rows_drained": delivered, "bytes_drained": total_bytes}


def close(session: ReportSession) -> None:
    """关闭游标、结束长读事务并断开连接（幂等）。"""
    with session.lock:
        if session.closed:
            return
        try:
            # 名称由 uuid 生成，不存在注入面；游标已关时 CLOSE 报错可忽略
            session.conn.execute(f"CLOSE {session.cursor_name}")
        except psycopg.Error:
            pass
        try:
            # READ ONLY 事务统一 rollback 结束
            session.conn.rollback()
        finally:
            session.conn.close()
            session.closed = True
    registry.remove(session)
