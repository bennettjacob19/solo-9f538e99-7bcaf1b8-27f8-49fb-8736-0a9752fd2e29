"""单 API 实例的预读缓存。

口径
----
* 只缓存“下一页”的未交付正文，按正文的 UTF-8 字节数（``body_bytes``）计总量；
* 总字节上限由 ``APP_PREFETCH_CACHE_BYTES`` 控制（默认 64 KiB，单实例口径）；
* 缓存是全局共享的 LRU：额度只够放一份预读时，后取页的报表会挤掉旧条目，
  自己的预读仍能落进缓存；
* 被挤掉/放不下的报表并没有丢数据——它仍可凭原 REPEATABLE READ 快照，从
  “最后实际交付的流水号之后”续页，已交付日志绝不会重扫。

缓存只影响性能与“命中时零 PostgreSQL 访问”，不承担正确性：任何条目都
可以随时被删除，报表仍能凭快照续页。
"""
from __future__ import annotations

import threading
import uuid
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any

from .config import settings


@dataclass
class CacheEntry:
    """某个报表紧接 ``start_after`` 之后的一段未读正文。"""

    rows: list[dict[str, Any]]
    start_after: int
    body_bytes: int

    @classmethod
    def build(cls, rows: list[dict[str, Any]], start_after: int) -> "CacheEntry":
        return cls(
            rows=list(rows),
            start_after=int(start_after),
            body_bytes=sum(int(r.get("body_bytes", 0)) for r in rows),
        )


class PrefetchCache:
    def __init__(self, capacity_bytes: int) -> None:
        self._capacity = max(0, int(capacity_bytes))
        self._guard = threading.RLock()
        self._entries: OrderedDict[uuid.UUID, CacheEntry] = OrderedDict()
        self._used_bytes = 0
        self.hits = 0
        self.misses = 0
        self.inserts = 0
        self.evictions = 0
        self.rejected = 0

    @property
    def capacity_bytes(self) -> int:
        return self._capacity

    # ------------------------------------------------------------ 内部

    def _drop_locked(self, report_id: uuid.UUID) -> CacheEntry | None:
        entry = self._entries.pop(report_id, None)
        if entry is not None:
            self._used_bytes -= entry.body_bytes
        return entry

    def _evict_locked(self) -> None:
        while self._entries:
            _, evicted = self._entries.popitem(last=False)
            self._used_bytes -= evicted.body_bytes
            self.evictions += 1

    # ------------------------------------------------------------ 接口

    def get(self, report_id: uuid.UUID, start_after: int) -> CacheEntry | None:
        """取恰好衔接 ``start_after`` 的预读条目。

        不衔接的旧条目已失效（游标/交付位置已变化），直接丢弃。
        """
        with self._guard:
            entry = self._entries.get(report_id)
            if entry is None:
                return None
            if entry.start_after != int(start_after):
                self._drop_locked(report_id)
                return None
            self._entries.move_to_end(report_id)  # LRU：命中即最近使用
            return entry

    def take(
        self, report_id: uuid.UUID, start_after: int, limit: int
    ) -> list[dict[str, Any]] | None:
        """从衔接 ``start_after`` 的预读里取至多 ``limit`` 行并原地消耗。

        返回 ``None`` 表示没有可用预读（无条目或不衔接）；返回列表则一定非空。
        剩余部分保留为新的条目，``start_after`` 同步推进，供后续页/转存继续使用。
        """
        with self._guard:
            entry = self._entries.get(report_id)
            if entry is None or entry.start_after != int(start_after):
                if entry is not None and entry.start_after != int(start_after):
                    self._drop_locked(report_id)
                return None
            take_n = min(max(0, int(limit)), len(entry.rows))
            if take_n <= 0:
                return None
            rows = entry.rows[:take_n]
            if take_n == len(entry.rows):
                self._drop_locked(report_id)
            else:
                entry.rows = entry.rows[take_n:]
                entry.start_after = int(rows[-1]["seq"])
                entry.body_bytes = sum(
                    int(r.get("body_bytes", 0)) for r in entry.rows
                )
                self._used_bytes -= sum(int(r.get("body_bytes", 0)) for r in rows)
                self._entries.move_to_end(report_id)
            return rows

    def put(
        self,
        report_id: uuid.UUID,
        rows: list[dict[str, Any]],
        start_after: int,
    ) -> CacheEntry | None:
        """写入/替换某报表的预读。

        容量不够时按 LRU 挤出旧条目；只要这一份正文本身不超过总上限，
        后来取页的报表总能把自己的预读放进来。
        """
        with self._guard:
            if not rows:
                self._drop_locked(report_id)
                return None
            entry = CacheEntry.build(rows, start_after)
            if self._capacity <= 0 or entry.body_bytes > self._capacity:
                # 单份都放不下：缓存空转，报表仍可凭快照续页
                self._drop_locked(report_id)
                self.rejected += 1
                return None
            self._drop_locked(report_id)
            while self._entries and self._used_bytes + entry.body_bytes > self._capacity:
                self._evict_locked()
            self._entries[report_id] = entry
            self._used_bytes += entry.body_bytes
            self.inserts += 1
            return entry

    def remove(self, report_id: uuid.UUID) -> CacheEntry | None:
        with self._guard:
            return self._drop_locked(report_id)

    def record_hit(self) -> None:
        with self._guard:
            self.hits += 1

    def record_miss(self) -> None:
        with self._guard:
            self.misses += 1

    def stats(self) -> dict[str, Any]:
        with self._guard:
            return {
                "capacity_bytes": self._capacity,
                "used_bytes": self._used_bytes,
                "entries": len(self._entries),
                "hits": self.hits,
                "misses": self.misses,
                "inserts": self.inserts,
                "evictions": self.evictions,
                "rejected": self.rejected,
                "entry_details": [
                    {
                        "report_id": str(rid),
                        "start_after": e.start_after,
                        "rows": len(e.rows),
                        "body_bytes": e.body_bytes,
                    }
                    for rid, e in self._entries.items()
                ],
            }


prefetch_cache = PrefetchCache(settings.prefetch_cache_bytes)
