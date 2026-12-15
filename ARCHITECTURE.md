# DataCollectorHub 架构

## 1. 目标与非目标

DataCollectorHub 是独立的数据采集工作台：

- 插件声明数据源、命令、schema、采集计划、查询路由。
- DataHub 负责 TableBatch 校验、幂等、事务写入、SQLite 存储、API key 和下游查询。
- 生产者（如 downloader-dcp）负责站点登录、抓取、协议细节和回调。

**非目标**：DataHub 不实现 DCP/ECP 的登录、页面抓取、加密、Cookie、分页或业务参数派生；这些属于 producer/插件。

## 2. 运行时组件

```text
FastAPI app (create_app + lifespan)
├─ /health, /health/ready
├─ /ingestion/v1/*          jobs / messages / table-batches / fanout
├─ /admin/*                 api-keys / schedules / plugins / maintenance
├─ /metadata, /plugins      query scope
├─ /api/v1/ops/table-stats  local admin
├─ /ops                     local-only HTML
└─ plugin query_routes      dynamic GET

Core
├─ plugin_runtime            manifest 校验与 handler 运行
├─ registry                  schema/row/scope 校验
├─ connectors                connector.type → ConnectorClient
├─ control/polling           poll jobs and aggregate parent state
├─ contracts                  插件规范与 producer 传输接口
├─ adapters/producer         HTTP /sync transport
├─ fanout_scheduler          fan-out tick
├─ job_service               统一触发/重试
└─ collection_plan_service   计划 CRUD/调度/执行

Storage
└─ DataHubStore
   ├─ sqlite.py              连接/DDL/迁移/job/message/query
   ├─ fanout_store.py        fan-out run/item
   ├─ job_queries.py         polling and parent/child queries
   ├─ schedule_store.py      计划/run/step
   └─ auth_store.py          API key
```

后台线程只在 lifespan 中启动：status poller、fan-out scheduler、collection scheduler。应用关闭时先停止计划等待，再 join 线程并释放入库线程池。

## 3. 数据流

### 3.1 命令触发

```text
POST /ingestion/v1/jobs
  → JobService.submit_command
  → 校验 command/params
  → 创建 ingestion_jobs(status=triggering)
  ├─ downloader_sync: connector.sync(/sync) → accepted/running
  └─ plugin_handler: 加载 handler → running
```

`connector.type` 经 `core/connectors.py` 工厂解析；内置 `downloader_sync`、`external_sync`、`http_json` 都走 `/sync`，插件可注册自定义 factory。没有 `base_url` 的 downloader 命令启动即失败。

### 3.2 TableBatch 入库

```text
POST /ingestion/v1/table-batches (ingestion scope)
  → 64MB 限制 + TableBatch v1 校验
  → BEGIN IMMEDIATE
  → message_id/idempotency_key/payload_hash 判定
  → validator: table/columns/scope/normalizer
  → writer: upsert / replace_scope / append
  → 写 ingestion_messages / table_writes / job 计数
  → COMMIT
```

- 同一 `message_id`/`idempotency_key` 重复 → `duplicate_accepted`。
- 同 key 不同 payload → 冲突，不覆盖成功记录。
- 失败批次会落库，原始 payload 默认保留 30 天；成功批次清空原始 payload。
- 业务表不存原始 JSON；未知字段只允许进 `unknown_fields`（`extra` 为旧别名）。

### 3.3 查询

插件 `query_routes` 在启动时注册。`query_filters` 生成显式 OpenAPI 参数；只支持等值过滤和 `limit/offset`。

```text
GET /api/v1/...?year=2026&prjCode=P1&limit=200
  → query scope
  → WHERE 等值过滤
  → {items,total,limit,offset}
```

`path_filters` 已移除；动态路径过滤不再支持。

### 3.4 fan-out

父 job 由插件 handler 创建 `fanout_runs`/`fanout_items`，scheduler tick：

1. 租约 claim；
2. 恢复 stale submitting；
3. 同步 submitted 子 job 终态；
4. 统计 + 连续失败；
5. 熔断/跳过 pending；
6. 在 `max_concurrency` 和 cooldown 内提交；
7. 全部终态后关闭父 job。

item 终态更新在一个 tick 内批量提交；submission/retry 即时提交，避免长事务包住外部调用。

派发前，在一个 SQLite 事务内把认领的 item 绑定到子 job 和首次 attempt，再以持久化的 producer job ID 调用 `/sync`。接管后继续查询已绑定的 producer job。超过状态核对时限仍无法确认接单的派发会标记为 `producer_submission_unconfirmed`，由运维核对后决定是否重试。升级前应等待旧调度器完成已认领的提交，让旧版缺少绑定记录的条目完成回填。

### 3.5 计划

插件 `plans` 首次写入 `scheduled_plans`，默认关闭。启用的每日计划初始化下次执行时间。scheduler tick 先清理过期心跳，再检查 `next_run_at`。创建和续跑均使用 `BEGIN IMMEDIATE` 保证同计划互斥。新 run 和所有已解析步骤一次提交，步骤绑定与 job 创建也在同一事务。续跑核对步骤完整性，复用仍在执行或已成功的 job。

长步骤等待时每轮询刷新 run 心跳；应用关闭时返回 `cancelled`，避免被 stale 清理误判。

## 4. 插件契约

### 4.1 plugin.yaml

```yaml
name: dcp
version: 10
display: {label: DCP}
connector:
  type: downloader_sync
  base_url: http://localhost:8010
  timeout_seconds: 30
commands:
  - name: refresh_annual_plans_current
    required_params: []
    trigger: {type: downloader_sync, job_type: annual_plans}
plans:
  - name: dcp_daily_update
    schedule_type: daily
    schedule_time: "02:00"
    config:
      wait_timeout_seconds: 3600
      poll_interval_seconds: 5
      steps:
        - {command: refresh_annual_plans_current, params: {}}
transient_error_keywords: [session_expired]
query_routes:
  - path: /api/v1/plan/projects
    table: dcp_plan_year_project
    query_filters: {year: year, prjCode: prjCode}
    default_limit: 200
    max_limit: 1000
```

- 命令只允许 `downloader_sync` 或 `plugin_handler`。
- `base_url` 必须是绝对 http(s) URL。
- 插件目录按名称隔离；坏插件默认跳过，`/health/ready` 返回 degraded；`DATAHUB_STRICT_PLUGINS=1` 时启动失败。
- 插件变更需重启，不支持热应用。
- `plugin_handler` 可声明 `trigger.context: operations`，以获取查询、fan-out、状态更新和子作业提交接口。现有 handler 声明继续使用原上下文。

### 4.2 tables.yaml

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

- `write_mode`: `upsert` / `replace_scope` / `append`。
- `scope_column_names` 用于 replace_scope 和自动 scope 索引。
- `indexes` 为查询过滤列建单列/复合索引。
- 每个插件在 `plugin_schema_versions` 独立记录 version/checksum；全局 registry 不再用 max 插件版本做门禁。
- 启动校验列类型、NOT NULL、primary key/unique、append 唯一索引、indexes；漂移拒绝启动。
- 新增可空列自动迁移；新增 NOT NULL 列、PK/write_mode 变更必须显式迁移。
- `replace_scope` 的完整数据必须通过一个 TableBatch 提交。空快照需要 `snapshot_complete=true` 或 `part_index=part_count=1`。

## 5. 存储

- 每个操作独立 SQLite 连接，WAL + `busy_timeout=30s` + `synchronous=NORMAL`。
- 业务表采用 response-aligned 列，附加入库元数据列（`_ingest_*`）。
- 元数据表：`ingestion_jobs`、`ingestion_messages`、`table_writes`、`schema_versions`、`api_keys`、`fanout_runs`、`fanout_items`、`scheduled_plans`、`scheduled_runs`、`scheduled_run_steps`。
- 单写者模型；fan-out tick 终态批量提交，入库使用有界线程池（`DATAHUB_INGEST_WORKERS`）和准入上限（`DATAHUB_INGEST_MAX_PENDING`，满时 429）。
- 设置 `DATAHUB_ARTIFACT_DIR` 时，成功批次按内容 hash 在文件系统归档原始 payload；业务表本身仍不存原始 JSON。
- 计划 run 可 `POST /admin/schedules/runs/{id}/resume` 从断点续跑；已完成步骤跳过。
- 每次提交/重试记录 `job_attempts`，job 行保留最新状态；`GET /ingestion/v1/jobs/{id}/attempts` 查询历史。
- attempt 可返回 `phase`，依次记录 `pending`、`dispatched`、`collecting` 和 `ingesting`，最终记录 `succeeded`、`partial`、`failed` 或 `cancelled`。旧记录的阶段可为空，现有 API 的 `status` 字段继续按原约定返回。
- producer 可在终态报告中提供 `sealed_message_count`，表示该 attempt 预期提交的 TableBatch 消息总数。DataHub 等到对应数量的不同消息完成事务再确认成功或部分成功。该字段允许为 0。旧 producer 沿用既有终态约定。

## 6. 安全

- API key 存 hash。admin 包含 query 权限，所有 ingestion 写请求均须单独授予 ingestion。
- 远端请求 fail-closed：缺失/无效 401，scope 不足 403。
- **本机 ops 例外**：`/ops` 仅 loopback，成功后下发 HttpOnly 本机 cookie；只有 loopback + cookie 的 admin/query 免 key；ingestion 始终需要 key。
- `run.py` 默认监听 `127.0.0.1`；对外部署需显式指定主机并依赖 key。
- 不要把 `/ops` 通过反向代理暴露；代理会把远端请求变成 loopback 源地址。
- dev key 仅在 `DATAHUB_DEV_MODE=1` 创建。
- 生产必须显式设置 `DATAHUB_CALLBACK_API_KEY`。

## 7. 运维

- 健康：`/health`、`/health/ready`；ready 包含 DB、表数、插件失败、fan-out 线程状态。
- 备份：`scripts/backup_sqlite.py`（在线 backup + integrity_check）。
- 环境检查：`scripts/mvp_check_env.py`。
- smoke：`scripts/mvp_smoke_check.py`。
- 日志：uvicorn 标准输出；后台线程异常记录 traceback。
- 时间：DB 存 DataHub 时区本地墙钟文本；所有 HTTP 响应带 `X-DataHub-Timezone` 和 `X-DataHub-Time-Format`。

## 8. 已知边界

容器与本地进程共用应用工厂、插件及存储实现。[容器入口](deploy/container.py) 以非 root 用户运行单 worker，并在数据卷内持有独占锁。Compose 的默认桥接网络使用独立的 producer 和回调地址，保留回环鉴权。详见[部署与回滚](docs/runbook/docker.md)。

- SQLite 单写者，极端并发仍可能排队；应用层写队列未实现。
- 查询只支持等值过滤和 limit/offset。
- 插件热加载不支持，变更需重启。
- 未注册业务表/字段会被拒绝（除非声明 overflow）。
- 计划调度依赖单实例 scheduler；多实例部署需要外部协调。
