"""报表转存（dump）：数据库暂存区 / API 本地卷两条路径。

容量口径（两个上限均为“新增正文字节上限”，暂存与成品都计入）
----------------------------------------------------------------
同一份新内容 B 字节，落库时先在 dump_staging 暂存、再 INSERT 进 report_archive，
两份在提交瞬间同时存在，因此数据库侧峰值新增 = 2B，判定条件：

    现有暂存 + 现有成品 + 2B <= db_staging_cap

本地卷同样两阶段：先写 report-<id>.jsonl.partial 暂存，再 rename 成成品
jsonl，提交瞬间两份共存，峰值新增也是 2B：

    卷内现有成品 + 现有半份 + 2B <= local_volume_cap

任一处放得下即转存，优先数据库；两处都放不下返回 507。
"""
from __future__ import annotations

import json
import pathlib
import threading
import uuid
from dataclasses import dataclass
from typing import Any

import psycopg

from . import db, reports
from .config import settings

# 同一报表的转存串行化（不同报表可并行）
_dump_locks: dict[uuid.UUID, threading.RLock] = {}
_dump_locks_guard = threading.RLock()


class InsufficientSpace(RuntimeError):
    """两处介质都放不下（HTTP 507）。"""


class DumpFailure(RuntimeError):
    """副本写失败，半份副本已清理，原事务与游标仍可用（HTTP 500）。"""


@dataclass
class DumpPlan:
    target: str
    rows_left: int
    bytes_left: int
    # 判定时的各介质现状
    db_staging_now: int
    db_archive_now: int
    local_finished_now: int
    local_partial_now: int
    db_fits: bool
    local_fits: bool


def _lock_for(report_id: uuid.UUID) -> threading.RLock:
    with _dump_locks_guard:
        lk = _dump_locks.get(report_id)
        if lk is None:
            lk = threading.RLock()
            _dump_locks[report_id] = lk
        return lk


def _build_plan(session: reports.ReportSession, db_cap: int, local_cap: int) -> DumpPlan:
    remaining = reports.estimate_remaining(session)
    with db.pool.connection() as conn:
        staging_now = db.db_staging_bytes(conn)
        archive_now = db.db_archive_bytes(conn)
    finished_now, partial_now = db.local_volume_bytes()
    b = remaining["bytes_left"]
    # 峰值 = 现状 + 暂存副本 + 成品副本（两份新内容共存的瞬间）
    db_fits = staging_now + archive_now + 2 * b <= db_cap
    local_fits = finished_now + partial_now + 2 * b <= local_cap
    if db_fits:
        target = "database"
    elif local_fits:
        target = "local_volume"
    else:
        target = "none"
    return DumpPlan(
        target=target,
        rows_left=remaining["rows_left"],
        bytes_left=b,
        db_staging_now=staging_now,
        db_archive_now=archive_now,
        local_finished_now=finished_now,
        local_partial_now=partial_now,
        db_fits=db_fits,
        local_fits=local_fits,
    )


def _create_job(
    report_id: uuid.UUID,
    plan: DumpPlan,
    db_cap: int,
    local_cap: int,
) -> uuid.UUID:
    dump_id = uuid.uuid4()
    with db.pool.connection() as conn:
        conn.execute(
            "INSERT INTO dump_job(dump_id, report_id, target, "
            "db_staging_limit, local_volume_limit, staging_peak_bytes, "
            "local_peak_bytes, status) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,'running')",
            (
                dump_id,
                report_id,
                plan.target,
                db_cap,
                local_cap,
                plan.db_staging_now + plan.db_archive_now + 2 * plan.bytes_left,
                plan.local_finished_now
                + plan.local_partial_now
                + 2 * plan.bytes_left,
            ),
        )
        conn.commit()
    return dump_id


# ================================================================ 数据库路径

def _run_database(
    session: reports.ReportSession,
    dump_id: uuid.UUID,
    fail_after_rows: int | None,
    plan: DumpPlan,
) -> dict[str, Any]:
    """暂存 → 成品，全程在一个独立事务里；失败整体回滚即“清掉半份副本”。"""
    conn = db.connect()  # 独立连接，与长读事务隔离，不阻塞新写入/新报表
    rows_copied = 0
    new_bytes = 0
    drained: dict[str, int] = {}
    origin_seq = session.last_seq
    try:
        conn.execute("BEGIN ISOLATION LEVEL READ COMMITTED")

        def consume(page: list[dict[str, Any]]) -> None:
            nonlocal rows_copied, new_bytes
            db.executemany(
                conn,
                "INSERT INTO dump_staging(report_id, seq, source, level, body, body_bytes) "
                "VALUES (%s,%s,%s,%s,%s,%s)",
                [
                    (
                        session.report_id,
                        r["seq"],
                        r["source"],
                        r["level"],
                        r["body"],
                        r["body_bytes"],
                    )
                    for r in page
                ],
            )
            rows_copied += len(page)
            new_bytes += sum(int(r["body_bytes"]) for r in page)

        drained = reports.drain(
            session, settings.dump_batch_size, consume, fail_after_rows
        )
        if rows_copied != plan.rows_left or new_bytes != plan.bytes_left:
            raise RuntimeError(
                f"实读 {rows_copied} 行/{new_bytes} 字节，与规划 "
                f"{plan.rows_left} 行/{plan.bytes_left} 字节不一致"
            )

        # 游标已读完：暂存转正（INSERT 唯一键保证重跑幂等，已交付页不会重复）
        conn.execute(
            "INSERT INTO report_archive(report_id, seq, source, level, body, body_bytes) "
            "SELECT report_id, seq, source, level, body, body_bytes "
            "FROM dump_staging WHERE report_id = %s "
            "ON CONFLICT (report_id, seq) DO NOTHING",
            (session.report_id,),
        )
        # 该报表的暂存副本使命完成，清理掉，保留成品
        conn.execute(
            "DELETE FROM dump_staging WHERE report_id = %s", (session.report_id,)
        )
        conn.execute(
            "UPDATE report SET last_seq=%s WHERE report_id=%s",
            (session.last_seq, session.report_id),
        )
        conn.commit()
    except Exception as exc:
        # 关键：回滚清掉所有半份暂存；长读事务连接不在此事务内，完全不受影响
        conn.rollback()
        conn.close()
        # drain 已把报表退回发起前的位置；这里只兜底 drain 成功后的收尾失败
        if session.last_seq != origin_seq:
            reports.reset_to(session, origin_seq, [])
        raise DumpFailure(f"数据库副本写入失败，半份副本已回滚清理: {exc}") from exc
    conn.close()
    return {
        "rows_copied": rows_copied,
        "new_bytes": new_bytes,
        "local_path": None,
        "rows_from_prefetch": drained.get("rows_from_prefetch", 0),
    }


# ================================================================ 本地卷路径

def _local_paths(report_id: uuid.UUID) -> tuple[pathlib.Path, pathlib.Path]:
    root = pathlib.Path(settings.local_volume_dir)
    root.mkdir(parents=True, exist_ok=True)
    partial = root / f"report-{report_id.hex}.jsonl.partial"
    finished = root / f"report-{report_id.hex}.jsonl"
    return partial, finished


def _run_local(
    session: reports.ReportSession,
    dump_id: uuid.UUID,
    fail_after_rows: int | None,
    plan: DumpPlan,
) -> dict[str, Any]:
    partial, finished = _local_paths(session.report_id)
    rows_copied = 0
    new_bytes = 0
    drained: dict[str, int] = {}
    origin_seq = session.last_seq
    fh = None
    try:
        # 暂存文件：每次（重）建，失败即删除，绝不留半份
        if partial.exists():
            partial.unlink()
        fh = partial.open("w", encoding="utf-8")

        def consume(page: list[dict[str, Any]]) -> None:
            nonlocal rows_copied, new_bytes
            for r in page:
                line = json.dumps(
                    {
                        "report_id": str(session.report_id),
                        "seq": r["seq"],
                        "source": r["source"],
                        "level": r["level"],
                        "body": r["body"],
                        "body_bytes": r["body_bytes"],
                        "created_at": r["created_at"].isoformat(),
                    },
                    ensure_ascii=False,
                )
                fh.write(line + "\n")
                new_bytes += len((line + "\n").encode("utf-8"))
            fh.flush()
            rows_copied += len(page)

        drained = reports.drain(
            session, settings.dump_batch_size, consume, fail_after_rows
        )
        if rows_copied != plan.rows_left or new_bytes != plan.bytes_left:
            raise RuntimeError(
                f"实读 {rows_copied} 行/{new_bytes} 字节，与规划 "
                f"{plan.rows_left} 行/{plan.bytes_left} 字节不一致"
            )
        fh.flush()
        fh.close()
        fh = None
        # 暂存 → 成品（同盘 rename 原子）；已交付页此前不会留下成品，
        # 若重跑时成品已存在则覆盖为完整版本
        partial.replace(finished)
        with db.pool.connection() as wconn:
            wconn.execute(
                "UPDATE report SET last_seq=%s WHERE report_id=%s",
                (session.last_seq, session.report_id),
            )
            wconn.commit()
    except Exception as exc:
        if fh is not None:
            fh.close()
        if partial.exists():
            partial.unlink()  # 清掉半份副本；成品 jsonl 不受影响
        # drain 已把报表退回发起前的位置；这里只兜底 drain 成功后的收尾失败
        if session.last_seq != origin_seq:
            reports.reset_to(session, origin_seq, [])
        raise DumpFailure(
            f"本地卷副本写入失败，半份副本 {partial.name} 已删除: {exc}"
        ) from exc
    return {
        "rows_copied": rows_copied,
        "new_bytes": new_bytes,
        "local_path": str(finished),
        "rows_from_prefetch": drained.get("rows_from_prefetch", 0),
    }


# ================================================================ 主流程

def execute_dump(
    report_id: uuid.UUID,
    db_cap: int,
    local_cap: int,
    fail_after_rows: int | None = None,
) -> dict[str, Any]:
    session = reports.registry.get(report_id)  # 报表已关则报 ReportClosedError
    with _lock_for(report_id):
        plan = _build_plan(session, db_cap, local_cap)
        if plan.target == "none":
            raise InsufficientSpace(
                f"空间不足：未读正文 {plan.bytes_left} 字节（{plan.rows_left} 行），"
                f"双份峰值需 {2 * plan.bytes_left}；"
                f"数据库现状 暂存{plan.db_staging_now}+成品{plan.db_archive_now}"
                f" 上限{db_cap}；本地卷现状 成品{plan.local_finished_now}"
                f"+半份{plan.local_partial_now} 上限{local_cap}"
            )
        dump_id = _create_job(report_id, plan, db_cap, local_cap)
        try:
            if plan.target == "database":
                result = _run_database(session, dump_id, fail_after_rows, plan)
            else:
                result = _run_local(session, dump_id, fail_after_rows, plan)
        except DumpFailure as exc:
            _mark_job(dump_id, "failed", str(exc), result=None)
            raise

        # 保全未读日志后关闭原事务
        reports.close(session)

        # 独立数据库连接确认原事务后端进程已消失，才允许报成功
        verify_conn = db.connect(autocommit=True)
        try:
            pid_gone = not db.backend_pid_alive(verify_conn, session.reader_pid)
            xact_row = verify_conn.execute(
                "SELECT count(*) AS active FROM pg_stat_activity "
                "WHERE pid = %s AND state IS NOT NULL",
                (session.reader_pid,),
            ).fetchone()
        finally:
            verify_conn.close()
        xact_value = xact_row["active"] if isinstance(xact_row, dict) else xact_row[0]
        xact_gone = int(xact_value) == 0
        if not (pid_gone and xact_gone):
            # 理论上不会发生：连接已 close 后端必退；如实报错而不是谎报成功
            _mark_job(
                dump_id,
                "failed",
                "独立连接核查发现原事务后端仍存在，不报成功",
                result=result,
            )
            raise DumpFailure("原事务未能确认结束")

        with db.pool.connection() as conn:
            finished_now, partial_now = db.local_volume_bytes()
            conn.execute(
                "UPDATE dump_job SET status='committed', rows_copied=%s, "
                "new_bytes=%s, local_path=%s, local_peak_bytes=%s, finished_at=now() "
                "WHERE dump_id=%s",
                (
                    result["rows_copied"],
                    result["new_bytes"],
                    result["local_path"],
                    finished_now + partial_now,
                    dump_id,
                ),
            )
            conn.execute(
                "UPDATE report SET status='archived', closed_at=now(), "
                "archived_dump_id=%s WHERE report_id=%s",
                (dump_id, report_id),
            )
            conn.commit()
            staging_after = db.db_staging_bytes(conn)
            archive_after = db.db_archive_bytes(conn)

        return {
            "dump_id": str(dump_id),
            "report_id": str(report_id),
            "target": plan.target,
            "status": "committed",
            "rows_copied": result["rows_copied"],
            "new_body_bytes": result["new_bytes"],
            "rows_from_prefetch": result.get("rows_from_prefetch", 0),
            "local_path": result["local_path"],
            "reader_pid": session.reader_pid,
            "original_transaction_ended": True,
            "verified_by_independent_connection": True,
            "actual_usage": {
                "database": {
                    "staging_bytes": staging_after,
                    "archive_bytes": archive_after,
                    "total_bytes": staging_after + archive_after,
                    "cap": db_cap,
                },
                "local_volume": {
                    "finished_bytes": finished_now,
                    "partial_bytes": partial_now,
                    "total_bytes": finished_now + partial_now,
                    "cap": local_cap,
                },
            },
            "plan": {
                "rows_left": plan.rows_left,
                "bytes_left": plan.bytes_left,
                "db_fits": plan.db_fits,
                "local_fits": plan.local_fits,
            },
        }


def _mark_job(
    dump_id: uuid.UUID,
    status: str,
    reason: str,
    result: dict[str, Any] | None,
) -> None:
    with db.pool.connection() as conn:
        conn.execute(
            "UPDATE dump_job SET status=%s, failure_reason=%s, finished_at=now() "
            "WHERE dump_id=%s",
            (status, reason, dump_id),
        )
        conn.commit()
