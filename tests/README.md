# Tests

维护测试面：`unit` + `integration`，不依赖 downloader-dcp 服务。需要落盘的 DB 使用 `tmp_path`/系统临时目录，不写入仓库。

## 运行

```bash
uv run --extra dev pytest tests/unit tests/integration -q
uv run --extra dev pytest tests/unit -q
uv run --extra dev pytest tests/integration -q
```

Windows 下 YAML/文本读取显式 `encoding="utf-8"`；CI 覆盖 Linux/Windows。

## unit/

| 文件 | 覆盖 |
|---|---|
| `test_validator.py` | row/scope、unknown_fields/extra、空 replace_scope |
| `test_writer_replace_scope.py` | replace_scope 删除/写入 |
| `test_writer_timestamps.py` | ingest 时间列与 upsert |
| `test_writer_append.py` | append 重复行 discarded |
| `test_normalizer_*.py` | normalizer 字段/日期/过滤 |
| `test_job_service.py` | JobService 提交/重试/查询/API 错误 |
| `test_collection_plan.py` | 计划 seed/执行/失败/timeout/心跳/取消 |
| `test_fan_out.py` | 项目域 fan-out/去重/统计 |
| `test_jobs_page.py` | jobs 分页/过滤/summary |
| `test_mvp_hardening.py` | health/backup/env/smoke |
| `test_plugin_assets.py` | manifest 严格校验/静态资产 |
| `test_plugin_isolation.py` | 坏插件/重名隔离、health、validate |
| `test_connectors.py` | connector factory/协议/自定义 transport |
| `test_schema_drift.py` | 类型/NOT NULL/checksum 漂移 |
| `test_query_indexes.py` | indexes 声明/创建 |
| `test_payload_retention.py` | 失败 payload 清理 |
| `test_sqlite_pragmas.py` | WAL/NORMAL/线程池 |
| `test_fanout_tick_batching.py` | tick 终态批量提交 |
| `test_ops_local_access.py` | /ops 仅 loopback、本机免 key、时区头 |

## integration/

| 文件 | 覆盖 |
|---|---|
| `test_fan_out_circuit_breaker.py` | scheduler/store、claim、熔断/恢复、父任务聚合 |
| `test_plugin_handler.py` | plugin handler 前缀隔离 |
| `test_status_poll.py` | 状态轮询、heartbeat/stale、parent/child 聚合 |
| `test_security_and_ingestion.py` | key/scope、SQL 白名单、幂等、失败落库、查询契约、schema 迁移、DTO |
| `test_concurrency.py` | SQLite 并发：重复入库、plan run 原子创建、retry CAS、fanout submit/close |

## 约定

- 真实 producer 验收使用 `scripts/mvp_smoke_check.py` 或 `/ops`，不在 pytest 中启动外部服务。
- 不提交测试数据库/产物；`conftest.py` 负责清理。
