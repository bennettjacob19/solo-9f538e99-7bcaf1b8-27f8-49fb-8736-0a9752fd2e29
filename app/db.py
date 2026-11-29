"""数据库连接池、建表播种、容量统计与独立连接核查。"""
from __future__ import annotations

import pathlib

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from .config import settings

# 管理/写入共用的连接池。报表长事务连接单独创建、不进池。
pool: ConnectionPool | None = None


def connect(dsn: str | None = None, *, autocommit: bool = False) -> psycopg.Connection:
    """开一个独立连接（用于长读事务和“另开连接核查”这类特殊用途）。"""
    conn = psycopg.connect(dsn or settings.dsn, autocommit=autocommit)
    return conn


def executemany(conn: psycopg.Connection, query: str, rows: list[tuple]) -> None:
    """psycopg3 的 executemany 挂在 cursor 上，统一封装。"""
    with conn.cursor() as cur:
        cur.executemany(query, rows)


def init_pool() -> None:
    global pool
    if pool is None:
        pool = ConnectionPool(
            settings.dsn,
            min_size=settings.pool_min,
            max_size=settings.pool_max,
            kwargs={"row_factory": dict_row},
            open=True,
        )


def close_pool() -> None:
    global pool
    if pool is not None:
        pool.close()
        pool = None


def init_schema() -> None:
    sql = pathlib.Path(settings.schema_path).read_text(encoding="utf-8")
    with pool.connection() as conn:
        conn.execute(sql)
        # 上次进程残留的 open 报表：其长事务连接已随进程消失，标记为 abandoned
        conn.execute(
            "UPDATE report SET status='abandoned', closed_at=now() "
            "WHERE status='open'"
        )
        _seed_if_empty(conn)
        conn.commit()


def _seed_if_empty(conn: psycopg.Connection) -> None:
    """写入可追加/更正/删除的 PostgreSQL 样例部署日志。"""
    count = conn.execute("SELECT count(*) AS n FROM deploy_log").fetchone()["n"]
    if count > 0 or settings.seed_rows <= 0:
        return
    samples = [
        ("ci-runner-1", "INFO", "流水线 #4821 开始构建 deploy-service:2.4.0"),
        ("ci-runner-1", "INFO", "镜像层缓存命中 11/14，拉取基础层 128MB"),
        ("node-a-07", "INFO", "kubelet 收到滚动更新指令，maxUnavailable=1"),
        ("node-a-07", "WARN", "就绪探针 /health 响应 1.8s 接近 2s 阈值"),
        ("node-b-03", "INFO", "旧副本连接排空开始，terminationGracePeriod=30s"),
        ("node-b-03", "ERROR", "任务 job-7731 中断：连接被对端 reset，已入重试队列"),
        ("scheduler", "INFO", "调度新副本到 node-b-03，资源请求 cpu=500m mem=512Mi"),
        ("node-b-03", "INFO", "容器 deploy-service 启动，版本 2.4.0，pid 1842"),
        ("node-b-03", "INFO", "迁移脚本 0042_add_region_idx 执行成功，耗时 312ms"),
        ("gateway", "WARN", "灰度流量切到 25%，错误率 0.02% 低于熔断阈值"),
        ("gateway", "INFO", "灰度流量切到 100%，旧副本缩容至 0"),
        ("ops", "INFO", "部署 #4821 完成，全链路校验通过，值班员已签收"),
    ]
    rows = samples[: settings.seed_rows]
    executemany(
        conn,
        "INSERT INTO deploy_log(source, level, body) VALUES (%s,%s,%s)",
        rows,
    )


# ---------------------------------------------------------------- 容量统计

def db_staging_bytes(conn: psycopg.Connection) -> int:
    """数据库暂存区当前全部正文用量（字节）。"""
    row = conn.execute(
        "SELECT coalesce(sum(body_bytes),0) AS n FROM dump_staging"
    ).fetchone()
    return int(row["n"])


def db_archive_bytes(conn: psycopg.Connection) -> int:
    """成品区当前全部正文用量（字节）。"""
    row = conn.execute(
        "SELECT coalesce(sum(body_bytes),0) AS n FROM report_archive"
    ).fetchone()
    return int(row["n"])


def local_volume_bytes() -> tuple[int, int]:
    """返回本地卷 (成品字节, 临时半份副本字节)，均只统计本卷目录内文件。"""
    root = pathlib.Path(settings.local_volume_dir)
    finished = partial = 0
    if root.exists():
        for p in root.rglob("*"):
            if p.is_file():
                if p.name.endswith(".partial"):
                    partial += p.stat().st_size
                else:
                    finished += p.stat().st_size
    return finished, partial


def backend_pid_alive(independent_conn: psycopg.Connection, pid: int) -> bool:
    """用独立连接判断某服务端进程（长事务所在后端）是否还在。

    独立连接的行工厂不固定（tuple 或 dict_row），统一用别名取列。
    """
    row = independent_conn.execute(
        "SELECT count(*) AS alive FROM pg_stat_activity WHERE pid = %s", (pid,)
    ).fetchone()
    value = row["alive"] if isinstance(row, dict) else row[0]
    return int(value) > 0
