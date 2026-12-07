# Scripts

本地运维脚本。

| 脚本 | 用途 | 参数 |
|---|---|---|
| `backup_sqlite.py` | 在线备份 + `integrity_check` | `--db` |
| `create_api_key.py` | 初始化/应急创建 API key | `--db`, `--name`, `--scopes`, `--token` |
| `mvp_check_env.py` | 环境变量检查 | 无 |
| `mvp_smoke_check.py` | smoke 验证（需 DataHub 运行） | `--base-url`, `--api-key`, `--run-plan` |

```bash
python scripts/backup_sqlite.py --db data/datahub_mvp.db
python scripts/create_api_key.py --name bootstrap-admin --scopes admin
python scripts/mvp_check_env.py
python scripts/mvp_smoke_check.py --base-url http://localhost:8000 --api-key <admin-key>
```
