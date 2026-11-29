"""FastAPI 入口：部署日志维护 + 长事务报表 + 报表转存。

启动后访问 /docs 可交互测试。核心流程：
1. POST /reports 打开一份报表（REPEATABLE READ 长事务 + 只进续页游标）；
2. GET /reports/{id}/pages 按流水号翻页；
3. POST /reports/{id}/dump 选择报表转存，分别填写数据库暂存区与
   API 本地卷的新增正文字节上限，任一处放得下即转存；
4. 转存保全未读日志后关闭原事务，并由独立连接确认事务结束才报成功。
"""
from __future__ import annotations

import contextlib
import uuid
from typing import Any

from fastapi import FastAPI, HTTPException
from psycopg.rows import dict_row
from pydantic import BaseModel, Field

from . import db, dump, reports
from .config import settings
from .prefetch import prefetch_cache


# ---------------------------------------------------------------- 模型

class LogCreate(BaseModel):
    source: str = Field(..., min_length=1, max_length=200)
    level: str = Field("INFO", max_length=20)
    body: str = Field(..., min_length=1)


class LogBatchCreate(BaseModel):
    items: list[LogCreate]


class LogCorrection(BaseModel):
    body: str | None = None
    level: str | None = None
    source: str | None = None


class DumpRequest(BaseModel):
    # 两个“新增正文字节上限”：分别约束数据库暂存区、API 本地卷；
    # 暂存与成品各一份，峰值按 2 倍新增正文核算（见 dump.py 模块说明）
    db_staging_cap: int = Field(..., ge=0, description="数据库暂存区新增正文字节上限")
    local_volume_cap: int = Field(..., ge=0, description="API 本地卷新增正文字节上限")
    fail_after_rows: int | None = Field(
        None,
        ge=1,
        description="演练用：写入指定行数后模拟副本写失败（半份副本会被清理）",
    )


# ---------------------------------------------------------------- 生命周期

@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    db.init_pool()
    db.init_schema()
    try:
        yield
    finally:
        db.close_pool()


app = FastAPI(
    title="部署日志维护 / 报表转存 API",
    version="1.0.0",
    description=(
        "值班员维护部署日志表的完整流程：长读事务报表按流水号翻页，"
        "转存到数据库暂存区或 API 本地卷，保全未读日志后结束原事务。"
    ),
    lifespan=lifespan,
)


# ---------------------------------------------------------------- 健康检查

@app.get("/health", tags=["system"])
def health() -> dict[str, Any]:
    with db.pool.connection() as conn:
        row = conn.execute("SELECT 1 AS ok").fetchone()
    return {"status": "ok", "db": row["ok"], "open_reports": reports.registry.list_open()}


# ---------------------------------------------------------------- 日志维护

@app.post("/logs", tags=["logs"], status_code=201)
def append_log(payload: LogCreate) -> dict[str, Any]:
    """追加一条部署日志（转存期间也可正常写入，新日志不在旧快照内）。"""
    with db.pool.connection() as conn:
        row = conn.execute(
            "INSERT INTO deploy_log(source, level, body) VALUES (%s,%s,%s) "
            "RETURNING seq, source, level, body, body_bytes, created_at",
            (payload.source, payload.level, payload.body),
        ).fetchone()
        conn.commit()
    return dict(row)


@app.post("/logs/batch", tags=["logs"], status_code=201)
def append_logs(payload: LogBatchCreate) -> dict[str, Any]:
    with db.pool.connection() as conn:
        db.executemany(
            conn,
            "INSERT INTO deploy_log(source, level, body) VALUES (%s,%s,%s)",
            [(i.source, i.level, i.body) for i in payload.items],
        )
        conn.commit()
    return {"inserted": len(payload.items)}


@app.get("/logs", tags=["logs"])
def list_logs(limit: int = 50, after_seq: int = 0) -> dict[str, Any]:
    """直接读最新数据（非快照），供维护时核对。"""
    with db.pool.connection() as conn:
        rows = conn.execute(
            "SELECT seq, source, level, body, body_bytes, created_at "
            "FROM deploy_log WHERE seq > %s ORDER BY seq LIMIT %s",
            (after_seq, limit),
        ).fetchall()
    return {"items": [dict(r) for r in rows], "count": len(rows)}


@app.patch("/logs/{seq}", tags=["logs"])
def correct_log(seq: int, payload: LogCorrection) -> dict[str, Any]:
    """更正日志（动态 SET，只改传入字段）。"""
    fields, params = [], []
    for col in ("body", "level", "source"):
        val = getattr(payload, col)
        if val is not None:
            fields.append(f"{col} = %s")
            params.append(val)
    if not fields:
        raise HTTPException(400, "至少提供一个待更正字段")
    params.append(seq)
    with db.pool.connection() as conn:
        row = conn.execute(
            f"UPDATE deploy_log SET {', '.join(fields)} WHERE seq=%s "
            "RETURNING seq, source, level, body, body_bytes, created_at",
            params,
        ).fetchone()
        conn.commit()
    if row is None:
        raise HTTPException(404, f"流水号 {seq} 不存在")
    return dict(row)


@app.delete("/logs/{seq}", tags=["logs"])
def delete_log(seq: int) -> dict[str, Any]:
    """删除日志（硬删除，维护操作）。"""
    with db.pool.connection() as conn:
        row = conn.execute(
            "DELETE FROM deploy_log WHERE seq=%s RETURNING seq", (seq,)
        ).fetchone()
        conn.commit()
    if row is None:
        raise HTTPException(404, f"流水号 {seq} 不存在")
    return {"deleted": seq}


# ---------------------------------------------------------------- 报表

@app.post("/reports", tags=["reports"], status_code=201)
def open_report() -> dict[str, Any]:
    """打开报表：新建 REPEATABLE READ 长读事务并声明只进续页游标，
    快照在此时固定。"""
    session = reports.registry.open()
    return {
        "report_id": str(session.report_id),
        "reader_pid": session.reader_pid,
        "snapshot_xact_id": session.xact_id,
        "page_size": settings.page_size,
        "status": "open",
    }


@app.get("/reports", tags=["reports"])
def list_reports() -> dict[str, Any]:
    """值班员视角：当前仍在翻页、需要先结束的报表事务。"""
    return {"open": reports.registry.list_open()}


@app.get("/reports/{report_id}/pages", tags=["reports"])
def get_page(report_id: uuid.UUID, limit: int | None = None) -> dict[str, Any]:
    """按流水号续页翻页（NO SCROLL 只进游标）。

    * 单 API 实例的预读缓存够一页时直接返回，不访问 PostgreSQL；
    * 需要查库时顺带预读下一页（最多多取 64 行），按 UTF-8 正文总量限容；
    * 若上一次转存副本写失败，本接口会先原样重放失败缓冲页（replayed=true），
      缓冲不清除、last_seq 不推进，等待重新转存，保证未读日志一行不丢。
    """
    try:
        session = reports.registry.get(report_id)
    except reports.ReportClosedError as exc:
        raise HTTPException(404, str(exc))
    page, replayed, from_prefetch = reports.fetch_page(
        session, limit or settings.page_size
    )
    return {
        "report_id": str(report_id),
        "next_cursor_last_seq": session.last_seq,
        "page_rows": len(page),
        "end_of_snapshot": len(page) == 0,
        "served_from_prefetch": from_prefetch,
        "replayed_from_failure_buffer": replayed,
        "items": page,
    }


@app.get("/reports/{report_id}/remaining", tags=["reports"])
def remaining(report_id: uuid.UUID) -> dict[str, Any]:
    try:
        session = reports.registry.get(report_id)
    except reports.ReportClosedError as exc:
        raise HTTPException(404, str(exc))
    info = reports.estimate_remaining(session)
    info.update(
        report_id=str(report_id),
        last_seq=session.last_seq,
        reader_pid=session.reader_pid,
        pending_page_rows=len(session.pending_page or []),
    )
    return info


@app.post("/reports/{report_id}/close", tags=["reports"])
def close_report(report_id: uuid.UUID) -> dict[str, Any]:
    """值班员直接结束一份报表事务（不走转存时使用）。"""
    try:
        session = reports.registry.get(report_id)
    except reports.ReportClosedError as exc:
        raise HTTPException(404, str(exc))
    pid = session.reader_pid
    reports.close(session)
    verify = db.connect(autocommit=True)
    verify.row_factory = dict_row
    try:
        ended = not db.backend_pid_alive(verify, pid)
    finally:
        verify.close()
    with db.pool.connection() as conn:
        conn.execute(
            "UPDATE report SET status='archived', closed_at=now() WHERE report_id=%s",
            (report_id,),
        )
        conn.commit()
    return {"report_id": str(report_id), "closed": True, "transaction_ended": ended}


# ---------------------------------------------------------------- 转存

@app.post("/reports/{report_id}/dump", tags=["dump"])
def dump_report(report_id: uuid.UUID, payload: DumpRequest) -> dict[str, Any]:
    """选择一份报表转存。

    * 分别填写数据库暂存区与 API 本地卷的新增正文字节上限；
    * 暂存与成品都计入，峰值按新增正文的 2 份核算；
    * 任一处放得下即转存（优先数据库），已交付的页不再复制；
    * 空间不足返回 507；副本写失败清理半份副本，原事务和游标仍可用（500）；
    * 成功后用独立数据库连接确认原事务已结束。
    """
    try:
        return dump.execute_dump(
            report_id,
            payload.db_staging_cap,
            payload.local_volume_cap,
            payload.fail_after_rows,
        )
    except reports.ReportClosedError as exc:
        raise HTTPException(404, str(exc))
    except dump.InsufficientSpace as exc:
        raise HTTPException(507, str(exc))
    except dump.DumpFailure as exc:
        raise HTTPException(500, str(exc))


@app.get("/volume", tags=["dump"])
def volume_usage() -> dict[str, Any]:
    """本地卷当前实际用量。"""
    finished, partial = db.local_volume_bytes()
    return {
        "root": settings.local_volume_dir,
        "finished_bytes": finished,
        "partial_bytes": partial,
        "total_bytes": finished + partial,
    }


@app.get("/prefetch", tags=["reports"])
def prefetch_usage() -> dict[str, Any]:
    """本 API 实例的预读缓存：上限、已用字节、条目与命中统计。"""
    return prefetch_cache.stats()


@app.get("/maintenance/long-transactions", tags=["maintenance"])
def long_transactions() -> dict[str, Any]:
    """维护视图：数据库里所有长事务/活动后端，核对报表事务是否真正结束。"""
    verify = db.connect(autocommit=True)
    verify.row_factory = dict_row
    try:
        rows = verify.execute(
            "SELECT pid, state, xact_start, query_start, wait_event_type, "
            "left(query, 120) AS query_head "
            "FROM pg_stat_activity WHERE datname = current_database() "
            "ORDER BY xact_start NULLS LAST"
        ).fetchall()
    finally:
        verify.close()
    return {"backends": [dict(r) for r in rows]}
