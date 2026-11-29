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
- 失败时游标已 `FETCH` 出的那一页缓存到会话 `pending_page`：`last_seq` 退回该页之前，
  `GET .../pages` 会带 `"replayed_from_failure_buffer": true` 原样重放且不清除缓冲，
  只有重新转存成功才清，保证 at-least-once、一行不丢。
- `fail_after_rows`（仅演练用）：写入指定行数后主动模拟副本写失败。

## 本地开发（无 Docker 时）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
export APP_DSN="postgresql://postgres@localhost:5432/appdb"
export APP_LOCAL_VOLUME=./volume
uvicorn app.main:app --reload
python -I tests/smoke_test.py     # 35 项端到端断言
```

## 目录

```
app/            FastAPI 应用（main 路由 / db 连接池 / reports 长事务 / dump 转存）
sql/schema.sql  五张表的 DDL
tests/          仅依赖标准库的端到端冒烟测试
docker-compose.yml / Dockerfile
```
