# DataCollectorHub 规则

## 职责

本项目是独立 DataHub：插件 schema/命令/计划/查询路由、TableBatch 入库、SQLite 存储、幂等、API key 和查询 API。

## 边界

- 不在本项目实现 DCP/ECP 登录、页面抓取、加密、Cookie、分页或风控。
- producer 是上游采集器，不是 DataHub 的一部分。
- 消费者只通过服务 API 访问数据。

## 服务

- 远端 API fail-closed：缺失/无效 key 401，scope 不足 403。
- loopback 例外：本机 admin/query API 免 key；`/ops` 仅 loopback，且不需要 key。
- ingestion API 始终需要 `ingestion` scope，不享受 loopback 免认证。
- 生产不得自动生成 dev key；`DATAHUB_DEV_MODE=1` 仅本地。
- 查询支持 `limit`（1..max_limit）与 `offset`；路由由插件 `query_routes` 注册，不手写。
- 所有 HTTP 响应带 `X-DataHub-Timezone` / `X-DataHub-Time-Format`；DB 时间为 DataHub 时区本地墙钟。

## 入库

- `POST /ingestion/v1/table-batches` 校验 TableBatch v1。
- 表 schema 来自 `plugins/*/tables.yaml`。
- `message_id`/`idempotency_key`/`payload_hash` 做重复与冲突检测。
- 未知表拒绝；未知列只有声明 `unknown_fields`（`extra` 兼容别名）时归集。
- 业务表不存原始 JSON。

## 插件

- 每个数据源一个插件目录。
- `plugin.yaml`：connector、commands、plans、transient keywords、scope_mappings、query_routes。
- `tables.yaml`：列、主键、write_mode、scope、indexes。
- 核心不包含数据源特定逻辑。
- 坏插件默认隔离；`DATAHUB_STRICT_PLUGINS=1` fail-fast。
- 插件变更需重启，不支持热应用。

## 存储

- response-aligned 业务表；`upsert`/`replace_scope`/`append`。
- scope 映射由插件声明。
- schema 变更必须升 `tables.yaml` version；类型/NOT NULL/checksum 漂移拒绝启动。
- 新增可空列自动迁移；新增 NOT NULL 列必须显式迁移。
- SQLite WAL + `synchronous=NORMAL`；入库线程池受 `DATAHUB_INGEST_WORKERS` 限制。
- fan-out tick 终态批量提交；submission/retry 即时提交。
