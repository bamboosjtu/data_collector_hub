# DataHub MVP 运维手册

## 1. 必需环境变量

| 变量 | 默认值 | 必需 | 说明 |
|------|--------|------|------|
| `DATAHUB_DB_PATH` | data/datahub_mvp.db | 否 | SQLite 数据库路径 |
| `DATAHUB_CALLBACK_BASE_URL` | http://localhost:8000 | 否 | 回调基础 URL |
| `DATAHUB_CALLBACK_API_KEY` | 无（dev 模式自动填充） | 生产必需 | 回调 API Key |
| `DATAHUB_DEV_MODE` | 0 | 否 | dev 模式开关；生产保持 0 |
| `DATAHUB_STRICT_PLUGINS` | 0 | 否 | 1=插件加载失败即拒绝启动；0=隔离坏插件，`/health/ready` 显示 degraded |
| `DATAHUB_FAILED_PAYLOAD_RETENTION_DAYS` | 30 | 否 | 失败消息原始 payload 保留天数；启动时清理，0=关闭 |
| `DATAHUB_INGEST_WORKERS` | 2 | 否 | 入库专用线程池上限 |
| `DATAHUB_PLUGIN_DIR` | plugins | 否 | 插件目录 |
| `DATAHUB_COLLECTION_SCHEDULER_ENABLED` | (空=false) | 否 | 采集调度器开关 |
| `DATAHUB_COLLECTION_SCHEDULER_TICK_SECONDS` | 30 | 否 | 调度器 tick 间隔 |
| `DATAHUB_TIMEZONE` | Asia/Shanghai | 否 | 默认业务时区；计划可用 plan.timezone 覆盖 |

## 2. 推荐生产默认值

- `DATAHUB_DEV_MODE=0`（默认）；仅本地开发使用 `1`
- `collection_scheduler_enabled: false`（手动触发更安全）
- 采集计划默认全部 disabled；确认数据正确后再启用 `dcp_daily_update`
- SQLite 路径：明确指定 `DATAHUB_DB_PATH`，确保目录存在且可写
- `DATAHUB_CALLBACK_API_KEY`：生产必须显式配置，且与 downloader-dcp 的 sink header 一致

## 3. 启动顺序

1. 启动 downloader-dcp：`cd downloader-dcp && uv run python -m downloader_dcp`
2. 启动 data-collector-hub：`uv run python run.py`
3. 检查 `/health`：`curl http://localhost:8000/health`
4. 检查 `/health/ready`：`curl http://localhost:8000/health/ready`（无需 API Key；启动后 fanout 线程应为 running）
5. 创建/确认 API Key：
   - 开发模式：`dev-admin-key`（仅 `DATAHUB_DEV_MODE=1` 时自动创建）
   - 生产模式：`uv run python scripts/create_api_key.py --name bootstrap-admin --scopes admin`
6. 打开 `/ops`：浏览器访问 http://localhost:8000/ops，输入 admin key
7. 手动 run smoke plan：在 `/ops` Schedules 标签页点击 Run Now，或
   `POST /admin/schedules/plans/dcp_initial_full_load/run`
8. 需要每日刷新时，在 `/ops` Schedules 页启用 `dcp_daily_update`，并设置 `DATAHUB_COLLECTION_SCHEDULER_ENABLED=1`

## 4. 健康检查

- `GET /health`：基础存活检查，无需认证
- `GET /health/ready`：就绪检查，包含 DB 连通性、fanout 线程状态；DB 故障返回 HTTP 503
- `GET /metadata`、`GET /plugins`、`GET /schemas`：需要 `query` scope

## 5. SQLite 备份

```bash
python scripts/backup_sqlite.py
python scripts/backup_sqlite.py --db /path/to/custom.db
```

备份文件输出到 `backups/` 目录，脚本会执行 `PRAGMA integrity_check`。建议在以下时机手动备份：

- 升级前
- 启用每日 schedule 前
- 大规模 fan-out 操作前

## 6. 采集计划开关

- 计划定义在 `plugins/*/plugin.yaml` 的 `plans`，启动时自动 seed，默认 disabled
- 开启计划：`PUT /admin/schedules/plans/<name>/enabled`，body `{"enabled": true}`（也可通过 /ops Schedules 页操作）
- 定时执行还需 `DATAHUB_COLLECTION_SCHEDULER_ENABLED=1`
- `dcp_initial_full_load` 是手动计划，不会被 scheduler 自动触发
- `dcp_daily_update` 是每日计划，默认 02:00 Asia/Shanghai
- 不要把递归/回补参数误设为超长区间；计划参数在 `plugin.yaml` 中显式声明

## 7. 环境检查

```bash
python scripts/mvp_check_env.py
```

## 8. Smoke 检查

```bash
python scripts/mvp_smoke_check.py --api-key <admin-key>
python scripts/mvp_smoke_check.py --api-key <admin-key> --run-plan dcp_initial_full_load
```

## 9. 常见问题

### database locked

- 原因：SQLite 并发写入冲突
- 处理：检查是否有多个进程写入同一 DB；确认只有单实例运行

### callback 401/403

- 原因：downloader-dcp 未发送 `X-API-Key`，或 key 没有 `ingestion` scope
- 处理：配置 downloader-dcp 的全局 sink header 为 `DATAHUB_CALLBACK_API_KEY` 对应 token

### 失败消息 payload 清理

- 默认保留 30 天，启动时清理 `ingestion_messages.status='failed'` 的 `received_payload_json`；错误文本/哈希/时间保留。
- 手动触发：`POST /admin/maintenance/purge-failed-payloads`（admin key）。
- 设 `DATAHUB_FAILED_PAYLOAD_RETENTION_DAYS=0` 关闭自动清理。

### plan run 长时间 running / stale

- 长步骤等待期间 executor 每轮询刷新 `scheduled_runs.updated_at`；若仍被误判 stale，检查 `wait_timeout_seconds` 与进程是否存活。
- 正常关闭会把在途等待标记为 `cancelled`；若进程被强杀，重启后由 `mark_stale_runs` 收口。

### SchemaMigrationError / schema type drift

- 原因：`tables.yaml` 改了列类型、NOT NULL 或同 version 改 schema，但未升 version/写迁移。
- 处理：升 `tables.yaml` 的 `version`，提供显式迁移（新增 NOT NULL 列需默认值/回填）；不要直接改生产 DB 绕过校验。

### no_connector

- 原因：downloader-dcp 未启动或 connector URL 不正确
- 处理：检查 downloader-dcp 运行状态和 plugin.yaml 中的 `connector.base_url`

### fanout partial

- 原因：部分子任务失败
- 处理：在 /ops Fan-out 标签页查看详情，使用 Retry Failed Children

### 计划没有自动运行

- 原因：计划 disabled，或 `DATAHUB_COLLECTION_SCHEDULER_ENABLED` 未开启，或 `next_run_at` 为空
- 处理：在 /ops Schedules 页启用计划并检查 next_run_at；手动 run 一次以初始化

## 10. 回滚方式

1. 停止 DataHub 服务
2. 还原 SQLite backup：`cp backups/datahub_YYYYMMDD_HHMMSS.sqlite data/datahub_mvp.db`
3. 回退 git commit：`git checkout <commit>`
4. 重启服务

## 11. API Key 管理

- 创建：`POST /admin/api-keys`（admin scope），或生产首次用 `scripts/create_api_key.py`
- 列表：`GET /admin/api-keys`（admin）
- 吊销：`DELETE /admin/api-keys/{key_id}`（admin）
- 所有受保护接口缺失/无效 key 返回 401，scope 不足返回 403
