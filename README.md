# 部署日志维护 / 报表转存服务

值班员维护部署日志表的完整工作流：先用**真实长读事务**打开报表（打开时固定快照、
按流水号续页翻页），维护前把还在翻页的报表**转存**到数据库暂存区或 API 本地卷，
保全未读日志后结束原事务。FastAPI + psycopg 3 实现，`docker compose` 一键启动。

## 一键启动

```bash
docker compose up --build
# API:   http://localhost:8000/docs   （Swagger 交互页，全部接口可直接试）
# PG:    localhost:55432  (postgres/postgres, 库 appdb)
# 本地卷: 容器内 /data/volume（docker 卷 local_volume）
```

启动时自动建表并播种 12 条样例部署日志（`APP_SEED_ROWS=0` 可关闭）。

## 核心概念与容量口径

| 对象 | 说明 |
| --- | --- |
| `deploy_log` | 部署日志主表，`seq` 为全局流水号，支持追加/更正/删除 |
| 报表 | 一条 `REPEATABLE READ READ ONLY` 长读事务 + `NO SCROLL` 只进服务端游标，快照在打开时固定，按 `seq` 翻页 |
| `dump_staging` | 数据库**暂存区**：转存先落这里，可整事务回滚清理 |
| `report_archive` | 数据库**成品区**：归档日志，`(report_id, seq)` 唯一，重跑幂等 |
| 本地卷 | `report-<id>.jsonl.partial`（暂存）→ `report-<id>.jsonl`（成品，原子 rename） |
| `dump_job` | 每次转存台账：预算、实际用量、状态、失败原因 |

**字节上限怎么算**：请求里分别填写两个「新增正文字节上限」
（`db_staging_cap`、`local_volume_cap`）。同一份新内容 B 字节要先暂存、再转成品，
提交瞬间暂存与成品两份共存，因此峰值新增按 **2B** 计入，判定条件：

- 数据库：`现有暂存 + 现有成品 + 2B ≤ db_staging_cap`
- 本地卷：`卷内现有成品 + 现有半份 + 2B ≤ local_volume_cap`

**任一处放得下即转存**（优先数据库），两处都放不下返回 `507 Insufficient Storage`。
已通过翻页/上次转存交付过的页不在快照剩余集合里，**不会重复复制**。

## 单实例预读缓存

值班员连续翻页时，API 实例会缓存**下一页**的未读正文，缓存够一页就直接返回，
不再访问 PostgreSQL（连续页登记也不落库，等下次真正查库时一并写回）。

- **触发**：确实需要查库取页时，顺带多取最多一页（`prefetch_limit`，**最多 64 条**，
  与请求的 `limit` 同量级）放进缓存；
- **上限**：按缓存的 UTF-8 正文总量（`body_bytes`）计，单实例总字节上限
  `APP_PREFETCH_CACHE_BYTES`（默认 65536，`0` 关闭）。全局共享一份 LRU；
- **公平性**：额度只够放一份预读时，后取页的报表会挤掉旧条目、自己的预读照样能放下；
- **被挤掉怎么办**：报表不会丢页——它仍凭原 `REPEATABLE READ` 快照，从
  **最后实际交付的流水号之后**重新声明只进游标续页，已交付日志绝不重扫；
- **口径一致**：未读统计、数据库转存、本地卷转存都从最后实际交付的 `last_seq`
  之后算起；转存写副本时直接使用仍在缓存里的未读正文（`rows_from_prefetch`）；
- `GET /prefetch` 可查看上限、已用字节、条目明细与命中/挤出统计；
  翻页响应里的 `served_from_prefetch` 标明本页是否零数据库访问。

## 标准操作流程（在 /docs 里点一遍即可）

1. `POST /reports` —— 打开报表，返回 `report_id`、长事务后端 `reader_pid`；
2. `GET /reports/{id}/pages?limit=5` —— 按流水号续页翻页；
3. （可选）`GET /reports/{id}/remaining` —— 查看未读行数与正文字节；
4. `POST /reports/{id}/dump` —— 填两个字节上限执行转存：
   - 成功：自动关闭原事务，并用**独立数据库连接**确认 `reader_pid` 已从
     `pg_stat_activity` 消失才返回 `committed`，响应含两个介质的实际用量；
   - `507`：空间不足，原事务和游标原样可用；
   - `500`：副本写失败，半份副本已清理（数据库回滚 / 删除 `.partial`），
     原事务与游标仍可用，可直接重试，不丢行不重复。
5. `GET /maintenance/long-transactions` —— 维护视图，核查库内长事务后端。

日志维护接口：`POST /logs`、`POST /logs/batch`、`PATCH /logs/{seq}`（更正）、
`DELETE /logs/{seq}`（删除）。转存期间这些写入和 `POST /reports` 新开报表都照常，
新日志只出现在新快照里，不影响正在转存的旧报表。

## 失败恢复语义

- **数据库路径**：暂存插入、成品转正放在一个独立事务里，任何失败整体 `ROLLBACK`，
  半份副本物理清除；承载长读事务的是另一条连接，完全不受影响。
- **本地卷路径**：先写 `.partial`，成功后原子 `rename` 成 `.jsonl`；失败立即删除
  `.partial`，已成品文件不受影响。
- 转存写失败后，`last_seq` 回到**发起前的位置**，本次自该位置起已交付过的行
  进入重放缓冲 `pending_page`：`GET .../pages` 会带
  `"replayed_from_failure_buffer": true` 原样重放且**不推进游标、不清除缓冲**；
  重试转存也从发起前的位置开始（不依赖已回滚/已删除的半份副本），
  只有重新转存成功才清，保证 at-least-once、一行不丢不重。
- 任何一页的 `FETCH` 前都会核对游标位置；预读被挤掉后按原快照
  `seq > last_seq` 重新声明游标，避免游标越界导致的丢行。
- `fail_after_rows`（仅演练用）：写入指定行数后主动模拟副本写失败。

## 本地开发（无 Docker 时）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
export APP_DSN="postgresql://postgres@localhost:5432/appdb"
export APP_LOCAL_VOLUME=./volume
export APP_PREFETCH_CACHE_BYTES=65536   # 单实例预读缓存上限（UTF-8 正文字节）
uvicorn app.main:app --reload
python -I tests/smoke_test.py     # 端到端断言（需 API 已启动）
python -I tests/logic_test.py     # 预读/续页/失败重放的纯逻辑自测（无需 PostgreSQL）
```

## 目录

```
app/            FastAPI 应用（main 路由 / db 连接池 / reports 长事务 / dump 转存 / prefetch 预读）
sql/schema.sql  五张表的 DDL
tests/          smoke_test 端到端冒烟 + logic_test 纯逻辑自测
docker-compose.yml / Dockerfile
```
