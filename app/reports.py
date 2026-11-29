"""报表会话：每份报表 = 一条 REPEATABLE READ 长读事务 + 一个只进服务端游标。

设计要点
--------
* 长事务连接独立创建、不进连接池，整个报表生命周期保持打开；
* 快照在事务第一条查询时固定，转存期间新写入的日志对它不可见；
* 游标声明为 NO SCROLL，只能按流水号向前翻页（续页游标），不能回退；
* 已交付页通过 ``last_seq`` 记录，转存只处理最后实际交付的流水号之后的部分；
* **预读**：确实要查库取页时顺带多取一页（``prefetch_limit`` 行，最多 64）
  放进实例级 LRU 缓存。缓存命中时翻页零 PostgreSQL 访问，连续页登记
  （``report.last_seq``）也只在内存里推进，等下次真正查库时再落库；
* **被挤掉的预读**：游标可能已越过尚未交付的预读，此时在同一条
  REPEATABLE READ 快照内按 ``seq > last_seq`` 重新声明游标再续读，
  绝不重扫已交付日志，也不丢未交付行；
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
from .prefetch import prefetch_cache

# 单次预读最多多取的行数（需求口径：最多多取 64 条）
PREFETCH_MAX_ROWS = 64

# 游标名只允许安全字符；after 只接受整数，不存在注入面
_CURSOR_SQL = (
    "DECLARE {name} NO SCROLL CURSOR FOR "
    "SELECT seq, source, level, body, body_bytes, created_at "
    "FROM deploy_log WHERE seq > {after} ORDER BY seq FOR READ ONLY"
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
    # 副本写失败时，本次转存自“发起前的位置”之后已经交付过、但随副本
    # 一并回滚/删除的行先缓存于此；重放不推进游标，重试也从这里开始。
    pending_page: list[dict[str, Any]] | None = None
    # 游标当前停在哪个流水号之后；None 表示需要（重新）声明。
    cursor_after: int | None = None
    # 游标是否已经声明过（CLOSE 一个不存在的游标会报错并中止事务）
    cursor_declared: bool = False
    # last_seq 只在内存中推进、尚未写回 report 表（缓存命中路径不碰 DB）
    last_seq_dirty: bool = False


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
            session = ReportSession(
                report_id=report_id,
                conn=conn,
                cursor_name=cursor_name,
                lock=threading.RLock(),
                reader_pid=reader_pid,
                xact_id=xact_id,
            )
            _declare_cursor(session, 0)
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


# ---------------------------------------------------------------- 游标与登记

def prefetch_limit(page_limit: int) -> int:
    """预读最多多取的行数：与翻页页大小同量级，且不超过 64。"""
    return max(1, min(int(page_limit), PREFETCH_MAX_ROWS))


def _declare_cursor(session: ReportSession, after: int) -> None:
    """在原快照内把只进游标重新定位到 ``seq > after`` 之后。

    预读可能让游标越过尚未交付的行；被挤掉时用它在同一条
    REPEATABLE READ 快照里续页，已交付日志不会重扫。
    """
    after = int(after)
    if session.cursor_declared:
        session.conn.execute(f"CLOSE {session.cursor_name}")
    session.conn.execute(
        _CURSOR_SQL.format(name=session.cursor_name, after=after)
    )
    session.cursor_after = after
    session.cursor_declared = True


def _read_cursor(
    session: ReportSession, after: int, limit: int
) -> list[dict[str, Any]]:
    """从 ``seq > after`` 起读至多 limit 行；游标不衔接时先按快照重定位。"""
    if limit <= 0:
        return []
    if session.cursor_after != int(after):
        _declare_cursor(session, after)
    rows = session.conn.execute(
        f"FETCH FORWARD {int(limit)} FROM {session.cursor_name}"
    ).fetchall()
    page = [dict(r) for r in rows]
    if page:
        session.cursor_after = int(page[-1]["seq"])
    return page


def _persist_last_seq(session: ReportSession) -> None:
    if not session.last_seq_dirty:
        return
    with db.pool.connection() as wconn:
        wconn.execute(
            "UPDATE report SET last_seq=%s WHERE report_id=%s",
            (session.last_seq, session.report_id),
        )
        wconn.commit()
    session.last_seq_dirty = False


def _advance(session: ReportSession, rows: list[dict[str, Any]]) -> None:
    if rows:
        session.last_seq = int(rows[-1]["seq"])
        session.last_seq_dirty = True


# ---------------------------------------------------------------- 翻页

def fetch_page(
    session: ReportSession, limit: int
) -> tuple[list[dict[str, Any]], bool, bool]:
    """翻一页：预读缓存够一页就直接返回，不访问 PostgreSQL。

    * 缓存命中整页：只在内存推进 ``last_seq``，续页登记也不落库；
    * 缓存不足一页 / 未命中：查库补齐并顺带预读下一页，落库登记；
    * 上次转存失败留下的重放缓冲优先原样返回，不推进游标（at-least-once）。

    返回 (rows, replayed_from_failure_buffer, served_from_prefetch)。
    """
    with session.lock:
        if session.closed:
            raise ReportClosedError("报表已关闭")
        if session.pending_page:
            return list(session.pending_page), True, False

        limit = max(1, int(limit))
        last = session.last_seq
        base = prefetch_cache.take(session.report_id, last, limit)
        if base is not None and len(base) == limit:
            # 缓存够一页：直接返回，零 PostgreSQL 访问（含续页登记）
            prefetch_cache.record_hit()
            _advance(session, base)
            return base, False, True
        prefetch_cache.record_miss()
        base = base or []

        # 需要查库：先把缓存命中期间延迟的续页登记落库（本来就在访问 DB）
        _persist_last_seq(session)
        try:
            after = int(base[-1]["seq"]) if base else last
            need = limit - len(base)
            more = _read_cursor(session, after, need)
            page = base + more

            ahead: list[dict[str, Any]] = []
            if more and len(more) == need:
                # 本页已取满，顺带预读紧接其后的下一页（最多 64 行）
                ahead = _read_cursor(
                    session, int(more[-1]["seq"]), prefetch_limit(limit)
                )
        except Exception:
            # 查库失败：已从缓存取出的半页原样放回，绝不因错误丢未读正文
            if base:
                prefetch_cache.put(
                    session.report_id, base, start_after=last
                )
            raise

        _advance(session, page)
        _persist_last_seq(session)
        if ahead:
            prefetch_cache.put(
                session.report_id, ahead, start_after=session.last_seq
            )
        else:
            prefetch_cache.remove(session.report_id)
        return page, False, False


def estimate_remaining(session: ReportSession) -> dict[str, int]:
    """在快照内统计“最后实际交付的流水号之后”的行数与正文字节。

    预读只改变游标位置，不改变 ``last_seq``；这里始终以 ``last_seq`` 为准，
    因此游标预读/被挤掉都不影响未读统计口径。
    """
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


# ---------------------------------------------------------------- 转存消费

def drain(
    session: ReportSession,
    batch_size: int,
    consume: Callable[[list[dict[str, Any]]], None],
    fail_after_rows: int | None = None,
) -> dict[str, int]:
    """把最后实际交付的流水号之后的全部未读行分批交给 consume。

    * 先补写上次失败的重放缓冲；
    * 再直接使用仍在预读缓存里的未读正文（写副本时零数据库访问）；
    * 缓存不够或被其他报表挤掉时，在原快照内按 ``seq > last_seq`` 续页，
      不重扫已交付日志。

    失败语义（“转存写失败 → 清半份副本，原事务和游标仍可用”）：
    * 任何异常都把 ``last_seq`` 退回**发起前的位置**，并把本次自该位置起
      已交付过的所有行缓存到 ``pending_page``；副本整体回滚/删除后，
      重放与重试都从发起前的位置开始，一行不丢、不重复；
    * 游标失配时下次按快照重新定位，长事务连接全程不动。
    """
    delivered = 0
    total_bytes = 0
    from_cache = 0
    with session.lock:
        if session.closed:
            raise ReportClosedError("报表已关闭")

        origin_seq = session.last_seq  # 发起前的位置
        consumed: list[dict[str, Any]] = []

        def _consume(page: list[dict[str, Any]]) -> None:
            nonlocal delivered, total_bytes
            consumed.extend(page)
            consume(page)
            delivered += len(page)
            total_bytes += sum(int(r["body_bytes"]) for r in page)
            session.last_seq = int(page[-1]["seq"])
            session.last_seq_dirty = True

        try:
            # 1. 先补写上次失败留下的重放缓冲（成功后才清缓冲）
            if session.pending_page:
                page = list(session.pending_page)
                _consume(page)
                session.pending_page = None
                if fail_after_rows is not None and delivered >= fail_after_rows:
                    raise RuntimeError(
                        f"注入故障：补写 {delivered} 行后模拟副本写入失败"
                    )

            # 2. 直接消费仍在缓存里的未读正文
            entry = prefetch_cache.get(session.report_id, session.last_seq)
            if entry is not None:
                page = list(entry.rows)
                prefetch_cache.remove(session.report_id)
                _consume(page)
                from_cache = len(page)
                if fail_after_rows is not None and delivered >= fail_after_rows:
                    raise RuntimeError(
                        f"注入故障：已写 {delivered} 行后模拟副本写入失败"
                    )

            # 3. 缓存不够/被挤掉：按原快照从最后实际交付的流水号之后续读
            while True:
                page = _read_cursor(
                    session, session.last_seq, int(batch_size)
                )
                if not page:
                    break
                _consume(page)
                if fail_after_rows is not None and delivered >= fail_after_rows:
                    raise RuntimeError(
                        f"注入故障：已写 {delivered} 行后模拟副本写入失败"
                    )
        except Exception:
            # 副本会整体回滚/删除：回到发起前的位置，缓冲本次已交付的行
            reset_to(session, origin_seq, consumed)
            raise

        _persist_last_seq(session)
    return {
        "rows_drained": delivered,
        "bytes_drained": total_bytes,
        "rows_from_prefetch": from_cache,
    }


def reset_to(
    session: ReportSession,
    origin_seq: int,
    delivered_rows: list[dict[str, Any]],
) -> None:
    """转存整体失败：回到发起前的位置，并保留可重放的已交付行。

    * ``last_seq`` 退回发起前的流水号，未读统计仍从那里算起；
    * 本次自该位置起已交付过的行放进 ``pending_page``，翻页重放/重试转存
      都从这里开始；
    * 游标标记为失配，下次按原快照 ``seq > last_seq`` 重新定位，
      重放不推进游标，也不重扫已交付日志。
    """
    with session.lock:
        session.pending_page = list(delivered_rows) if delivered_rows else None
        session.last_seq = int(origin_seq)
        session.last_seq_dirty = True
        session.cursor_after = None


def close(session: ReportSession) -> None:
    """关闭游标、结束长读事务并断开连接（幂等）。"""
    with session.lock:
        if session.closed:
            return
        prefetch_cache.remove(session.report_id)
        # 缓存命中期间延迟的续页登记在此落一次库，保持维护视图准确
        try:
            _persist_last_seq(session)
        except Exception:
            pass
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
