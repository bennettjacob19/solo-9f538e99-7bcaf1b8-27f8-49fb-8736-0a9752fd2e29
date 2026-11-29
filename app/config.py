"""集中配置：全部可通过环境变量覆盖，docker compose 与本地测试共用。"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    return int(raw) if raw not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    # 管理/写入连接池使用的 DSN（psycopg 连接串）
    dsn: str = os.environ.get(
        "APP_DSN", "postgresql://postgres@%2Ftmp:55432/appdb"
    )
    pool_min: int = _int("APP_POOL_MIN", 1)
    pool_max: int = _int("APP_POOL_MAX", 8)
    # API 本地卷根目录（转存成品 + 临时半份副本都在它下面）
    local_volume_dir: str = os.environ.get("APP_LOCAL_VOLUME", "/workspace/volume")
    schema_path: str = os.environ.get("APP_SCHEMA", "/workspace/sql/schema.sql")
    # 启动时自动播种的样例日志条数（0 表示不播种）
    seed_rows: int = _int("APP_SEED_ROWS", 12)
    # 单页/单批拉取的最大行数
    page_size: int = _int("APP_PAGE_SIZE", 5)
    dump_batch_size: int = _int("APP_DUMP_BATCH", 200)
    # 单 API 实例的预读缓存总上限（UTF-8 正文字节，按 body_bytes 计）。
    # 只缓存紧接下一页的未读正文；0 表示关闭预读（所有查询仍走快照）。
    prefetch_cache_bytes: int = _int("APP_PREFETCH_CACHE_BYTES", 64 * 1024)


settings = Settings()
