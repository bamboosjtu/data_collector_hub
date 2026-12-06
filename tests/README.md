# Tests

DataCollectorHub MVP 的维护测试面为 `unit` 和 `integration`。旧 `e2e/phase1-6` 阶段脚本绑定早期 DCP 表名、命令名和验收口径，已经删除；真实 downloader-dcp 联调不再通过这些过期 pytest 脚本表达。

## 目录结构

```text
tests/
  conftest.py   # 会话级临时目录清理
  unit/         # 纯逻辑 + 轻量 SQLite/TestClient + 插件静态资产校验
  integration/  # SQLite/Store/API 运行时边界测试，不依赖 downloader-dcp 服务
```

需要落盘的测试数据库使用系统临时目录（`tmp_path` / `tempfile.mkdtemp`），不写入仓库；文件读写显式 `encoding="utf-8"`。

## 运行方式

pytest 在 `dev` extra 中，必须显式安装：

```bash
# 当前维护的完整测试套件
uv run --extra dev pytest tests/unit tests/integration -q

# 单元测试
uv run --extra dev pytest tests/unit -q

# 集成测试
uv run --extra dev pytest tests/integration -q
```

Windows 下所有 YAML/文本读取显式使用 `encoding="utf-8"`；CI 同时跑 Linux/Windows。

## 测试清单

### unit/

| 文件 | 覆盖能力 |
|------|----------|
| `test_validator.py` | row/scope 校验、`unknown_fields`/`extra` 溢出、空 replace_scope 快照 |
| `test_writer_replace_scope.py` | replace_scope 删除/写入、空快照、scope 列 |
| `test_writer_timestamps.py` | `_ingest_created_at`/`_ingest_updated_at` 与 upsert |
| `test_writer_append.py` | append 模式重复行 discarded 统计 |
| `test_normalizer_substation.py` | substation normalizer 输出规则 |
| `test_normalizer_daily_meeting.py` | daily meeting 字段化、date 补全、wrapper 过滤 |
| `test_job_service.py` | JobService 提交/重试/查询、原地 retry、`__datahub` 内部参数、API 错误映射 |
| `test_collection_plan.py` | 泛化计划 seed、异步执行、失败/timeout、scheduler tick、next_run |
| `test_fan_out.py` | 项目域 fan-out、multi-year projectCode 去重、统计字段 |
| `test_jobs_page.py` | Jobs 服务端分页、过滤、summary 统计 |
| `test_mvp_hardening.py` | /health/ready、backup_sqlite、环境变量检查、smoke 验证 |
| `test_plugin_assets.py` | plugin.yaml 严格 manifest 校验、UTF-8 静态一致性、plans/关键字声明 |

### integration/

| 文件 | 覆盖能力 |
|------|----------|
| `test_fan_out_circuit_breaker.py` | fan-out scheduler、SQLite fanout store、并发 claim、熔断/恢复、父任务聚合边界 |
| `test_plugin_handler.py` | plugin handler 前缀校验，防止跨插件加载 |
| `test_status_poll.py` | downloader 状态轮询、heartbeat/stale 判定、parent/child job 聚合 |
| `test_security_and_ingestion.py` | fail-closed API key、table-stats 白名单、幂等四态、失败落库、查询 limit、schema 迁移、DTO |
| `test_concurrency.py` | 真实 SQLite 并发：重复入库抑制、plan run 原子创建、retry CAS、fanout submit/close |

## E2E 策略

旧 `tests/e2e` 套件已经移除。需要真实 downloader-dcp 验收时，使用 [docs/runbook/dcp-mvp-smoke-run.md](../docs/runbook/dcp-mvp-smoke-run.md) 中的人工验收步骤，且不要复用已废弃的 phase 脚本口径。
