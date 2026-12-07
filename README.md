# DataCollectorHub

DataCollectorHub 是独立 DataHub 服务。它通过插件声明 schema、采集计划、trigger 和 query routes，接收标准 TableBatch v1，负责 schema 校验、幂等写入、SQLite 存储、API key 授权和下游查询 API。

`downloader-dcp` 是外部 producer。DataCollectorHub 不实现 DCP 登录、页面抓取、瑞数、加密、分页、Cookie、业务参数派生或 DCP 协议细节。

## MVP Status

DCP MVP 已封板（2026-06-12），P5 系列加固已完成。当前能力：

- 基础域：年度计划、项目进度、关键人员 — 全量通过
- 项目域：杆塔、变电站、架线区段 fan-out（max_concurrency=5）— replace_scope 入库，远端删除数据不再残留
- 安全域：站班会 890 天回补 — 303,548 行，890/890 succeeded
- Fan-out 熔断器：date 和 project fan-out 均已验证
- Fan-out transient retry：session_expired / timeout 等可恢复错误自动重试（最多 2 次），不计入 consecutive failures；插件可通过 `transient_error_keywords` 扩展
- Fan-out auto-retry：子任务失败后自动原地重试一次（不创建新 job）
- Job 原地 retry：重试失败 job 时复用同一 ingestion_job_id，不创建新 job
- 项目域去重：multi-year fan-out 显式按 projectCode 去重
- Jobs 服务端分页：支持 limit/offset/status/source/q 等过滤，/ops UI 完整支持
- SQLite 稳定性：WAL + busy_timeout，connection-per-operation；启动时按 registry 差异自动新增缺失列

> 2026-12 安全与数据正确性加固：API Key 校验改为 fail-closed；删除默认公开的 dev key 自动注入；移除表名 SQL 注入；查询路由强制 limit 上限；失败入库批次落库；修复部分列 upsert 置 NULL、scope 删除错误、空快照 no-op、长任务 stale 误杀等问题；plan 长步骤每轮询刷新心跳，关闭时以 cancelled 收口。详见 git 提交记录。

详见 [docs/devlog/dcp-mvp-final-acceptance.md](docs/devlog/dcp-mvp-final-acceptance.md)。

## Quick Start

### 1. 配置环境变量

开发环境：

```powershell
$env:DATAHUB_DEV_MODE = "1"
$env:DATAHUB_CALLBACK_API_KEY = "dev-ingestion-key"
```

生产环境必须设置 `DATAHUB_DEV_MODE=0` 和显式的 `DATAHUB_CALLBACK_API_KEY`。默认 `DATAHUB_DEV_MODE=0`，不会自动创建 dev key。

### 2. 启动 DataHub

```powershell
uv run python run.py
```

`run.py` 使用 `uvicorn src.datahub.app:create_app --factory` 启动，后台线程只在应用 lifespan 中启动。

启动后确认：

```powershell
curl http://localhost:8000/health
# {"status":"ok","service":"datahub","schema_version":N}
```

### 3. 创建 API Key

开发模式（`DATAHUB_DEV_MODE=1`）首次启动会创建：

- `dev-admin-key`：scopes = admin, ingestion, query
- `dev-ingestion-key`：scopes = ingestion

生产模式不会自动创建 key。使用管理脚本创建第一个 admin key：

```powershell
uv run python scripts/create_api_key.py --name bootstrap-admin --scopes admin
```

之后可用：

```powershell
curl -X POST http://localhost:8000/admin/api-keys ^
  -H "X-API-Key: <admin-token>" ^
  -H "Content-Type: application/json" ^
  -d "{\"name\":\"reporting\",\"scopes\":[\"query\"]}"
```

### 4. 启动 downloader-dcp

```powershell
cd downloader-dcp
uv run python -m downloader_dcp
# 默认运行在 http://localhost:8010
```

DCP 站点凭证需在 downloader-dcp 侧配置。回调需要携带 `X-API-Key: <ingestion token>`；如果 downloader-dcp 不支持 per-job header，请在其全局 sink header 中配置。

### 5. 跑测试

```powershell
# 单元测试（无外部依赖）
uv run --extra dev pytest tests/unit/ -v

# 集成测试（需要 SQLite，不需要外部服务）
uv run --extra dev pytest tests/integration/ -v

# 全量本地测试
uv run --extra dev pytest tests/unit/ tests/integration/ -q
```

E2E 测试：旧的 `tests/e2e` 套件已移除（见 [tests/README.md](tests/README.md)）。真实 DCP 联调使用 [docs/runbook/dcp-mvp-smoke-run.md](docs/runbook/dcp-mvp-smoke-run.md) 中的人工验收步骤。

或使用 smoke 脚本（需要 DataHub 运行）：

```powershell
uv run python scripts/mvp_smoke_check.py --api-key dev-admin-key
```

### 6. 触发采集

```powershell
# CLI 方式
uv run python -m src.datahub.cli commands                    # 列出可用命令
uv run python -m src.datahub.cli trigger refresh_annual_plans_current
uv run python -m src.datahub.cli jobs                        # 查看 jobs
uv run python -m src.datahub.cli retry <job_id>              # 重试失败 job

# API 方式
curl -X POST http://localhost:8000/ingestion/v1/jobs ^
  -H "X-API-Key: dev-admin-key" ^
  -H "Content-Type: application/json" ^
  -d "{\"command\":\"refresh_annual_plans_current\"}"
```

完整 smoke 流程见 [docs/runbook/dcp-mvp-smoke-run.md](docs/runbook/dcp-mvp-smoke-run.md)。

## Architecture

```text
src/datahub/
  app.py                  # FastAPI app factory + lifespan-managed background threads
  settings.py             # environment-backed settings
  core/                   # plugin loading, registry, trigger runtime, fanout scheduler, time_utils
    services/             # job_service/job_types/child_retry, collection_plan_service/plan_executor/plan_types
  ingestion/              # TableBatch v1 models, validation, idempotency, service
  storage/                # SQLite DDL, migrations, metadata tables, write modes, fanout/schedule/auth mixins
  api/                    # health, metadata, ingestion, admin, ops, schedules, query routes

plugins/
  dcp/
    plugin.yaml           # connector type/base_url, commands, plans, query routes, transient keywords
    tables.yaml           # 12 DCP business table schemas（含 query 索引声明）
    normalizers.py        # 6 normalizers (plan_sgcc_year, plan_progress, plan_dept_key_personnel, line_section, substation, daily_meeting)
    fan_out.py            # project/date fan-out handlers

scripts/
  backup_sqlite.py        # SQLite 在线备份 + integrity_check
  create_api_key.py       # 引导/应急创建 API key
  mvp_check_env.py        # 环境变量完整性检查
  mvp_smoke_check.py      # MVP smoke 验证（9 项检查）

tests/
  unit/                   # 纯逻辑测试
  integration/            # 集成测试
```

采集计划由 `plugin.yaml` 的 `plans` 声明，core 只负责 seed 和执行；core 中不再包含 DCP 命令名、计划名或错误文案。

## API

认证：除 `GET /`、`GET /health`、`GET /health/ready`、`GET /ops` 页面外，所有 API 都需要 `X-API-Key`，并按 scope 校验（`admin` / `ingestion` / `query`）。缺失或无效 key 返回 401，scope 不足返回 403。

- `GET /health` — 基础存活检查
- `GET /health/ready` — 就绪检查（DB 连通性、fanout 线程状态；DB 故障返回 503）
- `GET /metadata` / `GET /plugins` / `GET /schemas` / `GET /schemas/{table_name}` — query scope
- `POST /ingestion/v1/jobs` — 触发采集（ingestion）
- `GET /ingestion/v1/jobs` — Job 列表（分页 + 过滤，admin）
- `GET /ingestion/v1/jobs/summary` — Job 状态统计摘要（admin）
- `GET /ingestion/v1/jobs/{id}` — Job 详情（admin；`?include_producer_status=true` 才返回 producer 原始状态）
- `GET /ingestion/v1/jobs/{id}/children` — 子任务列表（admin）
- `GET /ingestion/v1/fanout-runs` — fan-out run 列表（admin）
- `GET /ingestion/v1/jobs/{id}/fanout` — fan-out 详情（admin）
- `POST /ingestion/v1/jobs/{id}/retry` — 原地重试失败 job（复用同一 job_id，ingestion）
- `POST /ingestion/v1/jobs/{id}/retry-failed-children` — 重试 fan-out 失败子任务（ingestion）
- `POST /ingestion/v1/table-batches` — 入库回调（ingestion）
- `GET /ingestion/v1/messages` / `GET /ingestion/v1/messages/{id}`（admin；默认不返回原始载荷，`?include_payload=true` 显式获取）
- `GET /ingestion/v1/table-writes`（admin）
- `POST /admin/api-keys` / `GET /admin/api-keys` / `DELETE /admin/api-keys/{key_id}`（admin）
- `GET /admin/schedules/plans` / `GET /admin/schedules/plans/{name}`（admin）
- `PUT /admin/schedules/plans/{name}/enabled` — 启用/停用计划（admin，body `{"enabled": true}`）
- `POST /admin/schedules/plans/{name}/run` — 手动触发计划（admin）
- `GET /admin/schedules/runs` / `GET /admin/schedules/runs/{id}`（admin）
- `GET /ops` — Admin UI（Commands / Jobs / Fan-out / Schedules / Tables；API key 仅存于 sessionStorage）
- `GET /api/v1/ops/table-stats?table=<registered_table>` — 业务表行数统计（admin）
- Dynamic query routes from plugin `query_routes`（query，支持 `limit` 1..max_limit、`offset`，返回 `{items,total,limit,offset}`）

## Environment Variables

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `DATAHUB_DB_PATH` | `data/datahub_mvp.db` | SQLite 数据库路径 |
| `DATAHUB_PLUGIN_DIR` | `plugins` | 插件目录 |
| `DATAHUB_CALLBACK_BASE_URL` | `http://localhost:8000` | 回调基础 URL |
| `DATAHUB_CALLBACK_API_KEY` | 无（dev 模式自动填充 `dev-ingestion-key`） | 回调 API Key，**生产环境必须显式配置** |
| `DATAHUB_DEV_MODE` | `0` | dev 模式开关；仅 `1` 时创建公开 dev key 并输出 `db_path` |
| `DATAHUB_STRICT_PLUGINS` | `0` | `1` 时任一插件加载失败即启动失败；默认跳过坏插件并由 `/health/ready` 报告 |
| `DATAHUB_FAILED_PAYLOAD_RETENTION_DAYS` | `30` | 失败消息原始 payload 保留天数；0 关闭自动清理 |
| `DATAHUB_INGEST_WORKERS` | `2` | 入库 `asyncio` 专用线程池上限；避免默认线程池无限排队 |
| `DATAHUB_COLLECTION_SCHEDULER_ENABLED` | (空=false) | 采集调度器开关 |
| `DATAHUB_COLLECTION_SCHEDULER_TICK_SECONDS` | `30` | 调度器 tick 间隔（秒） |
| `DATAHUB_TIMEZONE` | `Asia/Shanghai` | DataHub 默认业务时区（计划可按 plan.timezone 覆盖） |

采集计划默认全部 disabled。启动后在 `/ops` 的 Schedules 页或通过 `POST /admin/schedules/plans/{name}/run` 手动触发；需要定时运行的计划请显式启用。

## Current Limitations

- SQLite 单写者；fan-out 并发受 `max_concurrency` 和 `cooldown_seconds` 共同控制
- 成功入库后 `ingestion_messages.received_payload_json` 会被清空；失败批次保留原始载荷供 admin 排障（默认 API 不返回）
- 回调认证为强制模式；downloader-dcp 必须发送 `X-API-Key`（推荐在其全局 sink header 中配置）
- connector 由 `connector.type` 经 `core/connectors.py` 工厂构建；内置 `downloader_sync`/`external_sync`/`http_json` 均走 `/sync`，插件可注册自定义 factory
- 插件按目录隔离加载：坏插件默认跳过，`/health/ready` 返回 `degraded` 和失败明细；`POST /admin/plugins/validate` 可校验目录，变更仍需重启生效
- schema 变更必须同时升 `tables.yaml` 的 `version`：启动会校验列类型/NOT NULL 与 version checksum，漂移时拒绝启动并提示迁移
- fan-out tick 的 item 终态更新在 tick 结束时批量提交；submission/retry 仍即时写入，应用层写队列留作极致并发优化
- fanout scheduler 始终运行（当有 connector 时），无独立开关
- 采集计划默认关闭，需手动启用；同一计划的 run-now 通过 `BEGIN IMMEDIATE` 原子去重，避免并发触发两次
- 查询路由只支持等值过滤和 limit/offset 分页，不支持复杂排序/全文检索

## Scripts

| 脚本 | 说明 |
|------|------|
| `scripts/backup_sqlite.py` | SQLite 在线备份（含 integrity_check） |
| `scripts/create_api_key.py` | 引导/应急创建 API key |
| `scripts/mvp_check_env.py` | 环境变量完整性检查 |
| `scripts/mvp_smoke_check.py` | MVP smoke 验证（9 项检查） |

## Packaging

仓库以源码运行（`uv run python run.py`）。`uv build` 生成的 wheel 包含 `src`、`plugins` 和 `run.py`，并保留 `datahub` console script；安装后仍需通过环境变量指定可写的 `DATAHUB_DB_PATH`。

## Documentation

- [docs/design/ecp-plugin-design.md](docs/design/ecp-plugin-design.md) — ECP 采集插件设计（附件、表格抽取、列映射/AI）
- [docs/runbook/mvp-ops-runbook.md](docs/runbook/mvp-ops-runbook.md) — 运维手册（环境变量、启动顺序、备份、常见问题）
- [docs/runbook/mvp-release-checklist.md](docs/runbook/mvp-release-checklist.md) — 发布前验收清单
- [docs/devlog/dcp-mvp-final-acceptance.md](docs/devlog/dcp-mvp-final-acceptance.md) — 最终联调验收报告（历史记录）
- [docs/runbook/dcp-mvp-smoke-run.md](docs/runbook/dcp-mvp-smoke-run.md) — DCP smoke 运行手册
