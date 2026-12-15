# 发布检查清单

## 容器发布

- [ ] 校验 [Compose 部署配置](docker.md) 及可选 host 覆盖配置
- [ ] 执行 `docker compose build datahub` 和 `python tests/docker/smoke.py`
- [ ] 核对镜像 SQLite 版本、单实例文件锁、回调密钥与数据卷归属
- [ ] 验证实际网络中的 producer 接单和回调，以及本机运维入口的来源限制
- [ ] 备份数据库和对应密钥，记录旧镜像版本并验证恢复

## 代码与配置

- [ ] `uv run --extra dev pytest tests/unit tests/integration -q` 全绿
- [ ] `uv run --extra dev ruff check src plugins tests scripts` 通过
- [ ] `uv build` 成功，wheel 包含 `run.py`、`plugins`、`src`
- [ ] 生产 `DATAHUB_DEV_MODE=0`
- [ ] 显式配置 `DATAHUB_CALLBACK_API_KEY`，与 producer sink header 一致
- [ ] `DATAHUB_DB_PATH` 目录存在且可写
- [ ] `DATAHUB_PLUGIN_DIR` 只包含预期插件

## 启动与健康

- [ ] `/health` 返回 ok
- [ ] `/health/ready` 返回 ok，无 `plugin_failures`
- [ ] `/ops` 只能从本机访问；远端访问 403
- [ ] 本机访问 /ops 后携带本机 cookie 可免 key 管理和查询，远端无 key 返回 401
- [ ] ingestion 无 key 返回 401，仅 admin 的 key 返回 403，已核对 producer、CLI 和本机运维写权限

## 数据

- [ ] 发布前已备份 SQLite
- [ ] schema version 已按需升级，启动无 `SchemaMigrationError`
- [ ] 查询路由 OpenAPI 参数正确，`limit` 上限生效
- [ ] 失败 payload 保留策略符合要求

## 采集

- [ ] 手动 run 计划成功
- [ ] fan-out 子任务成功/失败路径已验证
- [ ] 手工重试已核对 queued 数量、调度器并发上限及新 attempt 的回调归属
- [ ] 计划 enabled 状态符合预期
- [ ] scheduler 开关符合预期

## 回滚

- [ ] 记录当前 commit
- [ ] 记录 DB backup 路径
- [ ] 确认回滚步骤（停服务 → 还原 DB → 回退 commit → 重启）
