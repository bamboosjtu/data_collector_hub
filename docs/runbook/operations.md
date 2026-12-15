# DataHub 运维手册

本页说明原生 Python 运行方式。生产容器的初始化、网络、持久化、升级和回滚请使用 [Docker Compose 部署手册](docker.md)。

## 1. 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `DATAHUB_DB_PATH` | `data/datahub_mvp.db` | SQLite 路径 |
| `DATAHUB_PLUGIN_DIR` | `plugins` | 插件目录 |
| `DATAHUB_CALLBACK_BASE_URL` | `http://localhost:8000` | 回调 URL |
| `DATAHUB_CALLBACK_API_KEY` | 无（dev 自动 `dev-ingestion-key`） | 回调 key；生产必填 |
| `DATAHUB_CALLBACK_API_KEY_FILE` | 无 | 可替代直接传入回调 key，两种方式互斥 |
| `DATAHUB_CONNECTOR_DCP_URL` | 未设置 | 覆盖 DCP 插件默认 producer 地址 |
| `DATAHUB_DEV_MODE` | `0` | 1=创建 dev key/输出 db_path |
| `DATAHUB_STRICT_PLUGINS` | `0` | 1=坏插件 fail-fast；0=隔离并报告 |
| `DATAHUB_FAILED_PAYLOAD_RETENTION_DAYS` | `30` | 失败 payload 保留天数；0=关闭 |
| `DATAHUB_INGEST_WORKERS` | `2` | 入库线程池上限 |
| `DATAHUB_INGEST_MAX_PENDING` | `100` | 入库在途/排队上限，满时 429 |
| `DATAHUB_ARTIFACT_DIR` | 未设置 | 成功 payload 内容寻址归档目录；设置后写入 `ingestion/<sha>/` |
| `DATAHUB_COLLECTION_SCHEDULER_ENABLED` | 空=false | 计划调度开关 |
| `DATAHUB_COLLECTION_SCHEDULER_TICK_SECONDS` | `30` | 调度 tick |
| `DATAHUB_TIMEZONE` | `Asia/Shanghai` | 业务时区 |

生产默认：`DATAHUB_DEV_MODE=0`，显式配置 `DATAHUB_CALLBACK_API_KEY`，计划先保持 disabled。

## 2. 启动

```powershell
# 1. producer
cd downloader-dcp
uv run python -m downloader_dcp

# 2. DataHub
uv run python run.py

# 3. 健康
curl http://localhost:8000/health
curl http://localhost:8000/health/ready
```

`/health/ready` 返回 DB、表数、插件失败数、fan-out 线程状态；DB 故障返回 503。

## 3. 本机运维界面

浏览器访问：

```text
http://127.0.0.1:8000/ops
```

- `/ops` 只接受 loopback 请求，不需要 API key；页面会获得 HttpOnly 本机 cookie。
- 只有 loopback + 本机 cookie 的 admin/query 请求免 key；远端/无 cookie 仍强制 `X-API-Key`。
- ingestion 回调始终需要 `ingestion` scope，不走本机免认证。
- 触发和重试前在页面顶部输入 Ingestion key。页面仅在这些写请求中携带密钥，用后点击清除。管理密钥只有显式授予 `ingestion` 才能写入。
- `run.py` 默认监听 `127.0.0.1`；对外部署需显式 `--api-host`。
- 不要把 `/ops` 暴露到公网或不可信反向代理；反向代理会把远端请求变成 loopback 源地址。

## 4. API Key

- 开发：`dev-admin-key` / `dev-ingestion-key`，仅 `DATAHUB_DEV_MODE=1`。
- 生产首次：`uv run python scripts/create_api_key.py --name bootstrap-admin --scopes admin`。
- 后续：`POST /admin/api-keys`、`GET /admin/api-keys`、`DELETE /admin/api-keys/{key_id}`。
- 远端缺失/无效 key → 401；scope 不足 → 403。

## 5. 计划

- 插件 `plans` 启动时 seed，默认 disabled。
- 启用：`PUT /admin/schedules/plans/<name>/enabled`，body `{"enabled": true}`；也可在 `/ops` Schedules 页操作。
- 定时执行需要 `DATAHUB_COLLECTION_SCHEDULER_ENABLED=1`。
- `dcp_initial_full_load` 为手动计划；`dcp_daily_update` 默认每日 02:00（计划可覆盖时区）。
- 计划参数必须显式、有限；不要配置超长递归/回补区间。

## 6. 备份

```bash
python scripts/backup_sqlite.py
python scripts/backup_sqlite.py --db /path/to/custom.db
```

默认输出到 `backups/`，可用 `--output-dir` 指定目录。文件名包括时间、来源库名和随机后缀。脚本执行 `PRAGMA integrity_check`。升级、启用每日计划、大规模 fan-out 前手动备份，恢复前核对来源和业务记录。

## 7. 环境与 smoke

```bash
python scripts/mvp_check_env.py
python scripts/mvp_smoke_check.py --api-key <admin-key>
python scripts/mvp_smoke_check.py --api-key <admin-key> --run-plan dcp_initial_full_load
```

## 8. 时间语义

DB 存 DataHub 时区（默认 Asia/Shanghai）的本地墙钟文本；所有 HTTP 响应带：

```text
X-DataHub-Timezone: Asia/Shanghai
X-DataHub-Time-Format: local-wall-clock
```

对外系统对接时按 header 解释，不要假设 UTC。

## 9. 常见问题

### database locked

- 检查是否多个进程/实例写同一 DB；确认单实例。
- 查看入库延迟和 `DATAHUB_INGEST_WORKERS`。

### callback 401/403

- producer 未发送 `X-API-Key`，或 key 没有 `ingestion` scope。
- 检查 downloader-dcp 的全局 sink header 是否等于 `DATAHUB_CALLBACK_API_KEY`。

### 失败 payload 清理

- 默认保留 30 天，启动时清空 `failed` 消息的 `received_payload_json`。
- 手动：`POST /admin/maintenance/purge-failed-payloads`（admin）。
- 0 关闭自动清理。

### plan run 长时间 running / stale

- 长步骤每轮询刷新 `updated_at`；若仍 stale，检查 `wait_timeout_seconds` 与进程。
- 正常关闭将等待标记为 `cancelled`。启动、定时检查和手工续跑前都会核对过期心跳。续跑允许 failed、partial、cancelled，同一计划同时只运行一次。
- 续跑保留成功步骤，对仍在运行的 job 继续等待。旧 run 的步骤缺失或顺序与计划不符时会拒绝续跑，请核对已有采集结果再决定是否重跑。

### SchemaMigrationError

- 改了列类型/NOT NULL/同 version schema。
- 升 `tables.yaml` 的 `version` 并写显式迁移；新增 NOT NULL 列需默认值/回填。
- 改变写入模式、主键或替换范围时须显式迁移数据及索引，并在同一迁移中更新 `business_table_policies` 中对应表的策略。核对迁移后的行数、范围和唯一性，再启动新版本。可空性双向变化均需核对实际表结构。

### 插件加载失败 / degraded

- 查看 `/health/ready` 的 `plugin_failures`。
- 修复 manifest 后重启；`/admin/plugins/validate` 可预检。
- 生产需要 fail-fast 时设 `DATAHUB_STRICT_PLUGINS=1`。

### no_connector

- 检查 producer 和 `plugin.yaml` 的 `connector.base_url`（必须是绝对 http(s) URL）。

### fanout partial

- 在 `/ops` Fan-out 查看失败项，使用 Retry Failed Children。
- 返回的 `queued` 是入队数。通过 fan-out 详情核对实际派发和子任务结果。普通重试返回 `fanout_retry_required` 时，使用返回的 `parent_job_id` 打开父任务。
- `producer_submission_unconfirmed` 表示超时后仍未核实是否接单。按 attempts 中的 producer job ID 核对上游后再决定是否手动重试。

### 计划没有自动运行

- 检查计划 enabled、`next_run_at`、`DATAHUB_COLLECTION_SCHEDULER_ENABLED`。

## 10. 回滚

1. 停止 DataHub。
2. 还原 SQLite backup 到 `DATAHUB_DB_PATH`。
3. 回退 git commit。
4. 重启并检查 `/health/ready`。
