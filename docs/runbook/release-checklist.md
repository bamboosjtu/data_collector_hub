# DataHub MVP 发布前验收清单

## 1. Tests

```bash
uv run --extra dev pytest tests/unit tests/integration -q
```

期望：全部通过，0 failed。

## 2. Schema baseline 验证

确认以下字段/表存在：

- [ ] `ingestion_jobs.source`（TEXT NOT NULL DEFAULT 'api'）
- [ ] `ingestion_jobs.retry_of_job_id`（TEXT）
- [ ] `ingestion_messages.content_hash`（TEXT）
- [ ] `fanout_items.retry_count`（INTEGER NOT NULL DEFAULT 0）
- [ ] `fanout_items.next_attempt_at`（TEXT）
- [ ] `scheduled_plans` / `scheduled_runs` / `scheduled_run_steps`
- [ ] `schema_versions` 只有一个 `active = 1` 快照

验证命令：

```bash
python - <<'PY'
import sqlite3
conn = sqlite3.connect("data/datahub_mvp.db")
print(conn.execute("select count(*) from schema_versions where active=1").fetchone())
print([r[1] for r in conn.execute("pragma table_info(ingestion_messages)") if r[1] == "content_hash"])
PY
```

数据库升级：启动时会按 `tables.yaml` 自动 `ALTER TABLE ADD COLUMN` 缺失的可空列，并创建 `indexes` 声明的索引；类型/NOT NULL/checksum 漂移会拒绝启动。新增 NOT NULL 列必须写显式迁移，不再是 No-Go 条件。

## 3. 安全验收

- [ ] 无 `X-API-Key` 访问 `/ingestion/v1/jobs` 返回 401
- [ ] `ingestion` key 访问 `/admin/api-keys` 返回 403
- [ ] 生产 `DATAHUB_DEV_MODE=0` 时不存在 `dev-admin-key`
- [ ] `GET /api/v1/ops/table-stats?table=not_registered` 返回 404
- [ ] 查询路由 `?limit=abc` / `?limit=-1` 返回 422，`?limit=999999` 被 `max_limit` 截断

## 4. P0/P1/P2/P3 集成结论

| 阶段 | 内容 | 结论 |
|------|------|------|
| P0 | JobService / source / retry 状态保护 | PASS |
| P1 | 自动采集计划 / scheduler | PASS |
| P2 | 单 job retry + fan-out failed children retry | PASS |
| P3 | Admin UI 可操作闭环 | PASS |
| Security | fail-closed API key、SQL 注入修复、查询限流 | PASS |

## 5. Smoke check

```bash
python scripts/mvp_smoke_check.py --api-key <admin-key>
```

期望：所有检查 `[OK]`；9 项检查包括 schema_versions active 校验。

## 6. Backup

```bash
python scripts/backup_sqlite.py
```

期望：输出备份文件路径，文件大小 > 0，integrity_check 通过。

## 7. Rollback 方式

1. 停止 DataHub 服务
2. 还原 SQLite backup：`cp backups/datahub_YYYYMMDD_HHMMSS.sqlite data/datahub_mvp.db`
3. 回退 git commit：`git checkout <commit>`
4. 重启服务

## 8. Known Limitations

- SQLite MVP single-node，不支持多实例并发写入
- Admin UI（/ops）为最小可用版本，vanilla HTML/CSS/JS
- 不支持 PostgreSQL / Celery / Kafka / RabbitMQ
- DCP 远端失败仍可能产生 partial 状态
- 采集计划默认关闭，需手动启用
- 回调认证强制；downloader-dcp 必须发送 `X-API-Key`
- fanout scheduler 始终运行（当有 connector 时），无独立开关

## 9. Go/No-Go 判断

### Go 条件（全部满足）

- [ ] `uv run --extra dev pytest tests/unit tests/integration -q` 全部通过
- [ ] `python scripts/mvp_smoke_check.py --api-key <admin-key>` 全部 OK
- [ ] 无 P0 安全问题（无 key 访问被拒、table-stats 不再接受未注册表）
- [ ] 无 callback 401/403（downloader-dcp 已配置全局 sink header）
- [ ] 无 database locked 错误
- [ ] 无 no_connector 错误（downloader-dcp 已启动）
- [ ] 已确认计划参数与回溯窗口

### Block 条件（任一出现则 No-Go）

- 测试失败
- Smoke check 失败
- 无 key 可访问受保护接口
- callback 认证完全不通
- DB 路径不可写
