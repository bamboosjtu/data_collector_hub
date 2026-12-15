# DataCollectorHub

DataCollectorHub 是独立的数据采集工作台：插件声明数据源、schema、命令、采集计划和查询路由；DataHub 负责 TableBatch 校验、幂等写入、SQLite 存储、API key 授权和下游查询。

`downloader-dcp` 是外部 producer。DataHub 不实现 DCP 登录、页面抓取、加密、分页、Cookie 或 DCP 协议参数。

## 状态

- 生产基线：DCP 计划/项目/安全域已接入；fan-out、熔断、原地重试、计划调度和 `/ops` 本机运维界面可用。
- 第二个数据源（ECP）目前是独立采集脚本/设计，尚未接入 DataHub 插件。
- 测试基线：`uv run --extra dev pytest tests/unit tests/integration -q` 全绿；具体数量以当前 CI 为准。

## 架构

```text
src/datahub/
  app.py                  FastAPI factory + lifespan 后台线程
  settings.py             环境变量配置
  core/
    connectors.py         connector 工厂（按 connector.type）
    plugin_loader.py      plugin.yaml/tables.yaml 加载与校验
    registry.py           schema registry + 行校验
    fanout_scheduler.py   fan-out 调度
    time_utils.py         DataHub 时区
    services/             job / collection plan
  contracts/              producer 传输接口
  control/                状态轮询与父任务汇总
  adapters/producer/      HTTP /sync 传输
  ingestion/              TableBatch v1、幂等、事务写入
  storage/                SQLite DDL/迁移/写入模式/存储 mixin
  api/                    health/metadata/ingestion/admin/ops/schedules/query

plugins/dcp/
  plugin.yaml             connector、commands、plans、query_routes、瞬态错误关键字
  tables.yaml             DCP 业务表 schema、write_mode、scope、indexes
  normalizers.py          DCP 响应 → TableBatch
  fan_out.py              fan-out handler

scripts/                  备份、API key、环境检查、smoke 检查
tests/                    unit / integration
```

### 核心流程

1. **触发**：`POST /ingestion/v1/jobs` 或计划调度 → `JobService` → 外部 `/sync` 或 plugin handler。
2. **入库**：producer 回调 `POST /ingestion/v1/table-batches` → schema 校验 → 幂等检查 → 单事务写业务表与元数据。
3. **查询**：插件 `query_routes` 动态注册；按 `query_filters` 显式参数过滤，返回 `{items,total,limit,offset}`。
4. **fan-out**：父 job 按 item 提交子 job；scheduler 负责租约、并发、冷却、重试、熔断和关闭。
5. **计划**：插件 `plans` seed 到 `scheduled_plans`；scheduler tick 到点触发，run 步骤按顺序执行。

## Docker Compose 单机部署

推荐使用 Linux 容器运行一个 DataHub 实例，producer 独立部署。下例适用于源码构建和全新数据卷。启动前阅读 [Compose 部署与恢复手册](docs/runbook/docker.md)，根据网络位置确认 producer 地址和回调地址。

```sh
docker compose build datahub
docker compose run --rm --no-deps datahub init
docker compose up -d --no-build --wait
docker compose ps
```

初始化会一次性输出管理员和操作员密钥，请妥善保存。默认发布到宿主机 `127.0.0.1:8000`。桥接模式下通过带 key 的 API 管理，`/ops` 仍严格限制回环来源。需要本机运维界面时，Linux 可使用 [host 配置](compose.host.yaml)。

数据库、回调密钥、归档和备份使用独立本地卷。保持 Compose 项目名稳定，升级时先备份并停止旧实例。推送正式版本标签 `vX.Y.Z` 时，CI 会在测试通过后发布 GHCR 镜像及部署包。

## 本地快速开始

### 1. 环境

```powershell
$env:DATAHUB_DEV_MODE = "1"
$env:DATAHUB_CALLBACK_API_KEY = "dev-ingestion-key"
uv run python run.py
```

开发模式首次启动会创建 `dev-admin-key`（admin/ingestion/query）和 `dev-ingestion-key`（ingestion）。生产必须设置 `DATAHUB_DEV_MODE=0` 并显式配置 `DATAHUB_CALLBACK_API_KEY`；不会自动创建 dev key。

确认：

```powershell
curl http://localhost:8000/health
curl http://localhost:8000/health/ready
```

### 2. 创建 API key

```powershell
uv run python scripts/create_api_key.py --name bootstrap-admin --scopes admin
```

后续可通过 `POST /admin/api-keys` 创建 query/ingestion key。仅有 `admin` 的 key 可以管理和查询，触发、重试、入库必须显式授予 `ingestion`。升级前请核对 producer 和 CLI 使用的 key。

### 3. 启动 producer

```powershell
cd downloader-dcp
uv run python -m downloader_dcp
# 默认 http://localhost:8010
```

DCP 凭证在 producer 侧配置；回调必须携带 `X-API-Key: <ingestion token>`。

### 4. 触发与查看

```powershell
uv run python -m src.datahub.cli commands
uv run python -m src.datahub.cli trigger refresh_annual_plans_current
uv run python -m src.datahub.cli jobs
```

本机运维界面：<http://127.0.0.1:8000/ops>。`/ops` 仅接受 loopback 请求，不需要 API key；打开页面会获得 HttpOnly 本机 cookie，携带该 cookie 的 loopback admin/query 请求免 key，远端/无 cookie 仍强制认证。`run.py` 默认只监听 `127.0.0.1`。

### 5. 测试

```powershell
uv run --extra dev pytest tests/unit tests/integration -q
uv run --extra dev ruff check src plugins tests scripts
```

`scripts/mvp_smoke_check.py` 需要 DataHub 已运行：

```powershell
uv run python scripts/mvp_smoke_check.py --api-key dev-admin-key
```

## API

认证规则：

- `GET /`、`GET /health`、`GET /health/ready` 公开。
- `GET /ops` 仅 loopback；成功后下发 HttpOnly 本机 cookie。
- 仅“loopback + 本机 cookie”的 admin/query API 免 key；远端/无 cookie 必须 `X-API-Key`。
- ingestion API 始终需要 `ingestion` scope，不享受本机免认证。
- 在 `/ops` 的 Ingestion key 输入框中填入有该权限的 key 后可触发和重试。密钥只在当前页面使用，清除或离开页面后需重新输入。
- 缺失/无效 key → 401；scope 不足 → 403。

主要端点：

| 端点 | Scope | 说明 |
|---|---|---|
| `POST /ingestion/v1/jobs` | ingestion | 触发命令 |
| `GET /ingestion/v1/jobs` | admin | 分页/过滤 job |
| `GET /ingestion/v1/jobs/summary` | admin | 状态汇总 |
| `GET /ingestion/v1/jobs/{id}` | admin | job 详情；`include_producer_status=true` 可选 |
| `GET /ingestion/v1/jobs/{id}/children` | admin | 子 job |
| `GET /ingestion/v1/jobs/{id}/attempts` | admin | JobAttempt 历史 |
| `GET /ingestion/v1/fanout-runs` | admin | fan-out run 列表 |
| `GET /ingestion/v1/jobs/{id}/fanout` | admin | fan-out 详情 |
| `POST /ingestion/v1/jobs/{id}/retry` | ingestion | 普通任务原地重试。已绑定 fan-out 的父子任务返回 409 和父任务 ID |
| `POST /ingestion/v1/jobs/{id}/retry-failed-children` | ingestion | 从父任务重试失败子项，可传 `item_indexes`。202 返回 `queued` 排队数、`submitted=0` 和 `skipped` 跳过数 |
| `POST /ingestion/v1/table-batches` | ingestion | TableBatch 回调 |
| `GET /ingestion/v1/messages` | admin | 消息审计；`include_payload=true` 才返回原始载荷 |
| `GET /ingestion/v1/table-writes` | admin | 写入审计 |
| `POST/GET/DELETE /admin/api-keys` | admin | API key 管理 |
| `GET /admin/schedules/plans` | admin | 计划列表 |
| `PUT /admin/schedules/plans/{name}/enabled` | admin | 启停计划 |
| `POST /admin/schedules/plans/{name}/run` | admin | 手动触发计划 |
| `POST /admin/schedules/runs/{id}/resume` | admin | 从失败/中断 run 续跑，跳过已完成步骤 |
| `GET /admin/schedules/runs` | admin | 计划 run 列表 |
| `POST /admin/plugins/validate` | admin | 校验插件目录；变更需重启生效 |
| `POST /admin/maintenance/purge-failed-payloads` | admin | 清理过期失败 payload |
| `GET /metadata`、`/plugins`、`/schemas` | query | 元数据 |
| `GET /api/v1/ops/table-stats` | admin | 表行数 |
| 插件 `query_routes` | query | 等值过滤 + limit/offset |

查询参数由 `query_filters` 动态声明到 OpenAPI；`limit` 范围 `1..max_limit`，`offset >= 0`。响应统一为 `{items,total,limit,offset}`。

所有响应带：

```text
X-DataHub-Timezone: Asia/Shanghai
X-DataHub-Time-Format: local-wall-clock
```

## 插件契约

`plugin.yaml`：

```yaml
name: dcp
version: 10
connector:
  type: downloader_sync      # downloader_sync / external_sync / http_json / 自定义 factory
  base_url: http://localhost:8010
  timeout_seconds: 30
commands:
  - name: refresh_annual_plans_current
    trigger: {type: downloader_sync, job_type: annual_plans}
plans:
  - name: dcp_daily_update
    schedule_type: daily
    schedule_time: "02:00"
    config: {steps: [...]}
transient_error_keywords: [session_expired]
```

`tables.yaml`：

```yaml
version: 7
tables:
  dcp_plan_year_project:
    dataset_key: plan_sgcc_year
    write_mode: upsert
    primary_key: [year, prjCode]
    scope_column_names: [year]
    indexes: [[prjCode]]
    columns:
      year: {type: string, nullable: false}
      prjCode: {type: string, nullable: false}
      prjName: {type: string, nullable: true}
```

- 每个插件独立记录 `plugin_schema_versions`（version/checksum）；新增低版本插件不会因全局 max 版本失败。
- 启动校验列类型/NOT NULL、primary key/unique、append 唯一索引、indexes；漂移拒绝启动。
- 缺失可空列自动 `ALTER TABLE ADD COLUMN`；新增 NOT NULL 列、PK/write_mode 变更必须显式迁移。

在一个 TableBatch 中提交完整的 `replace_scope` 快照：

```json
{"snapshot_complete": true, "snapshot_id": "..."}
```

每个表须显式提供 `rows` 列表。清空范围时发送 `rows: []`，并用 `snapshot_complete=true` 或显式单片 `part_index=part_count=1` 声明完整。producer 须在提交前汇总多片快照。显式 `unknown_fields` 或兼容列 `extra` 应为对象，原始响应封装字段会被过滤。
- `query_filters` 列建议声明 `indexes`。
- 插件目录隔离加载；坏插件默认跳过并在 `/health/ready` 报告；`DATAHUB_STRICT_PLUGINS=1` 恢复 fail-fast。
- 插件变更不支持热应用，必须重启。

## 配置

| 变量 | 默认 | 说明 |
|---|---|---|
| `DATAHUB_DB_PATH` | `data/datahub_mvp.db` | SQLite 路径 |
| `DATAHUB_PLUGIN_DIR` | `plugins` | 插件目录 |
| `DATAHUB_CONNECTOR_DCP_URL` | 使用插件默认值 | 覆盖 DCP producer 地址，原生默认为 `http://localhost:8010` |
| `DATAHUB_CALLBACK_API_KEY_FILE` | 未设置 | 从文件读取回调密钥，与直接传入密钥互斥 |
| `DATAHUB_CALLBACK_BASE_URL` | `http://localhost:8000` | 回调 URL |
| `DATAHUB_CALLBACK_API_KEY` | 无（dev 自动 `dev-ingestion-key`） | 回调 key；生产必填 |
| `DATAHUB_DEV_MODE` | `0` | dev key/`db_path` 输出 |
| `DATAHUB_STRICT_PLUGINS` | `0` | 1=坏插件 fail-fast |
| `DATAHUB_FAILED_PAYLOAD_RETENTION_DAYS` | `30` | 失败 payload 保留天数；0 关闭 |
| `DATAHUB_INGEST_WORKERS` | `2` | 入库线程池上限 |
| `DATAHUB_INGEST_MAX_PENDING` | `100` | 入库在途/排队上限；满时返回 HTTP 429 |
| `DATAHUB_ARTIFACT_DIR` | 未设置 | 成功后原始 payload 的内容寻址归档目录；不设置则清空不归档 |
| `DATAHUB_COLLECTION_SCHEDULER_ENABLED` | 空=false | 计划调度器开关 |
| `DATAHUB_COLLECTION_SCHEDULER_TICK_SECONDS` | `30` | 调度 tick |
| `DATAHUB_TIMEZONE` | `Asia/Shanghai` | 业务时区 |

## 存储与并发

- SQLite WAL，`busy_timeout=30s`，`synchronous=NORMAL`，每操作独立连接。
- 入库使用 `BEGIN IMMEDIATE`，幂等判断和业务表写入在同一事务。
- `payload_hash` 是 producer 幂等标识；服务端另算 `content_hash` 检测重试内容漂移，两者不要求相等。
- 消息 ID 与幂等键双向绑定。同一消息重投须保留 producer job、采集 run、数据集和范围标识。新的 attempt 使用新的消息 ID 及幂等键。身份不符返回 409，已成功消息原样重放仍返回 `duplicate_accepted`。
- fan-out 的手动和自动重试统一排队，调度器按并发上限、冷却和熔断状态派发，已有的子任务保留 ID 并增加 attempt。
- fan-out tick 的 item 终态更新按 tick 批量提交；submission/retry 即时提交。
- 应用层写队列尚未实现；极端并发下仍可能排队。
- 失败消息原始 payload 默认保留 30 天，启动时清理；成功消息会清空原始 payload。

## 已知边界

- SQLite 单写者；fan-out 并发受 `max_concurrency` 与 `cooldown_seconds` 控制。
- 查询只支持等值过滤和 limit/offset，不支持排序/全文检索。
- 计划 run 的并发创建由 `BEGIN IMMEDIATE` 原子去重；跨进程仍依赖单 DB 写锁。
- `/ops` 仅本机；不要把它暴露到公网或不可信反向代理。
- ECP 采集脚本仍在 `tmp/ecp_attach.py`，未纳入 DataHub 插件。

## 文档

- [ARCHITECTURE.md](ARCHITECTURE.md) — 当前架构与数据流
- [SQLite-Single-Writer.md](SQLite-Single-Writer.md) — SQLite 并发与写入模型
- [docs/runbook/operations.md](docs/runbook/operations.md) — 运维手册
- [docs/runbook/release-checklist.md](docs/runbook/release-checklist.md) — 发布检查清单
- [docs/design/ecp-plugin-design.md](docs/design/ecp-plugin-design.md) — ECP 采集设计
