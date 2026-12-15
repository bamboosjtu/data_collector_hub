# DataCollectorHub 单机部署

生产建议使用 Docker Engine 的 Linux 容器和 Docker Compose v2.24.4 或更高版本。Compose 默认只运行一个 DataHub，采集器单独部署。一个数据库目录只能运行一个服务实例，禁止共享网络文件系统、横向扩容和多 Uvicorn worker。升级时先停旧实例。

## 首次运行

在仓库根目录或解压后的部署包目录执行。保留同一个 `COMPOSE_PROJECT_NAME`，改名会选中另一套数据卷。已有 `.env` 时保留原配置。

```sh
cp .env.example .env
docker compose config --quiet
```

Windows PowerShell 可以用 `Copy-Item .env.example .env`。先按下文确定网络模式和两个服务地址，再选择一种镜像来源。

| 来源 | 获取方式 |
| --- | --- |
| 源码构建 | 保持 `DATAHUB_IMAGE=data-collector-hub:local`，执行 `docker compose build datahub` |
| 正式部署包 | 使用包内指定的 GHCR 版本，私有包需先登录，再执行 `docker compose pull datahub` |
| 离线部署包 | 把 `DATAHUB_IMAGE` 设为 `data-collector-hub:local`，执行 `docker load -i datahub-linux-amd64.tar.gz` |

使用以下命令初始化并启动。初始化只需在首次使用空卷时运行一次。请在可信终端执行，立即将输出的两把密钥存入密码管理器，避免在流水线日志中执行初始化。

```sh
docker compose run --rm --no-deps datahub init
docker compose up -d --no-build --pull never --wait
docker compose ps
docker compose logs --tail 80 datahub
```

- `admin` 管理和查询，`ingestion` 供运维人员触发和重试。二者分开授权。重跑初始化会核对已有回调密钥，不重新打印或重置密钥。运行期间不能再次初始化。
- 回调使用第三把独立的随机 ingestion 密钥，保存在私有 `keys` 卷内的 `/keys/callback`。库内仅存哈希。只向受信任的 producer 发送回调信息，跨主机应使用受保护的网络和 HTTPS。不要将密钥复制到镜像、源代码或日志。
- 遗失操作员密钥时可在受信任的宿主机执行 `docker compose exec datahub python scripts/create_api_key.py --name replacement --scopes ingestion`。管理员密钥使用 `--scopes admin`。随后吊销旧密钥。
- 正式容器拒绝开发模式。服务启动要求数据库及对应的 callback 文件同时存在并通过验证。原生模式仍支持 `DATAHUB_CALLBACK_API_KEY`，也可选用 `DATAHUB_CALLBACK_API_KEY_FILE`，两者互斥。
- 初始计划关闭。验证回调后再设置 `DATAHUB_COLLECTION_SCHEDULER_ENABLED=1` 并按需启用具体计划。`/health/ready` 反映数据库、插件和后台线程，不能替代真实采集验收。容器探针解析 JSON，必要组件异常会变为 unhealthy。重启策略处理进程退出，单纯不健康需要运维排查。

## 通信方式

默认桥接模式下，宿主机从 `http://127.0.0.1:8000` 访问 API。外部访问需要显式调整 `DATAHUB_PUBLISH_IP`、防火墙以及 TLS 入口。容器内部服务监听 8000，宿主机映射端口通过 `DATAHUB_PORT` 配置。

| 场景 | DATAHUB_CONNECTOR_DCP_URL | DATAHUB_CALLBACK_BASE_URL |
| --- | --- | --- |
| 默认，producer 在宿主机 | `http://host.docker.internal:8010` | `http://127.0.0.1:8000`，默认随映射端口调整 |
| 两个独立服务接入共同的可信 Docker 网络 | `http://downloader-dcp:8010` | `http://datahub:8000` |
| 不同主机 | 从 DataHub 可达的采集器地址 | 从 producer 可达的 DataHub 地址 |

回调填写基础地址，DataHub 自动追加 `/ingestion/v1/table-batches`。桥接模式使用 host-gateway，必须确认 producer 在该地址可达。Linux 宿主机仅监听回环的 producer 通常需要下述 host 模式。插件通过 `connector.base_url_env` 声明允许覆盖的 `DATAHUB_CONNECTOR_*` 变量，未设置时保留 YAML 默认值。

### 本机运维

`/ops` 只允许回环请求。桥接映射到宿主机回环端口时，应用通常看到网关来源，此时拒绝访问是预期行为。请用带 key 的 API 管理，或在 Linux 单机上改用 host 模式。服务禁用代理来源头，不将整个 Docker 网段视为本机。禁止反向代理暴露 `/ops`。

在 Linux 上需要同机浏览器和同机 producer 时，使用下面的配置。host 模式共享宿主机网络并取消端口映射，强制使用 `127.0.0.1:8000`，要求端口空闲。切换前先停止旧服务。后续操作使用相同的两个 `-f` 参数。Docker Desktop 的 host 网络依赖平台支持和启用状态，优先使用桥接模式或保留原生启动。

```sh
docker compose -f compose.yaml -f compose.host.yaml config --quiet
docker compose -f compose.yaml -f compose.host.yaml up -d --no-build --pull never --wait
```

同机浏览器访问 `http://127.0.0.1:8000/ops`，操作员密钥仅用于写操作。

## 数据与升级

| 本地命名卷 | 容器目录 | 说明 |
| --- | --- | --- |
| db | `/data` | 数据库、WAL、共享内存和进程锁 |
| keys | `/keys` | 受限的明文回调密钥，需单独加密备份 |
| artifacts | `/artifacts` | 设置 `DATAHUB_ARTIFACT_DIR=/artifacts` 后保存成功回调原文 |
| backups | `/backups` | 在线备份，需另行复制到独立存储 |

**保留数据卷。** 常规停止使用 `docker compose stop` 或 `docker compose down`。不要执行 `down -v`。容器使用 UID/GID 10001，改用本地目录挂载时需确保四个目录均对该账号可写。镜像内置插件和表定义，升级需按 schema 版本兼容性检查。

1. 暂停新任务及计划，核对在途派发和回调，等待收尾。记录当前镜像版本、配置和卷名称。
2. 在线备份并校验完整性，记下输出文件名。将备份复制到独立安全存储，同时保存对应密钥卷、配置和需要的归档数据。数据库备份不包含其余卷。
3. 停止旧实例，更新 `.env` 中的镜像版本并拉取，或构建新版。使用同一项目名重建服务。升级无需再次执行 init。
4. 核对 ready、插件、历史记录、密钥权限和一次真实采集，再恢复计划。

```sh
docker compose exec datahub python scripts/backup_sqlite.py --output-dir /backups
docker compose cp datahub:/backups/. ./backups/
docker compose stop datahub
docker compose pull datahub
docker compose up -d --no-build --pull never --wait
```

### 恢复和回滚

先单独保留故障现场和新增数据，核对目标文件名及对应的密钥卷。恢复会覆盖当前数据库，备份之后的新记录需要另行处理。将镜像切回与目标数据库对应的版本。下例使用已有备份卷，替换示例文件名。

```sh
docker compose stop datahub
docker compose run --rm --no-deps datahub restore --from-backup /backups/SELECTED.sqlite
docker compose up -d --no-build --pull never --wait
```

恢复命令检查 SQLite 完整性和回调密钥归属，使用 SQLite backup API 写入目标库。旧镜像无法直接降级不兼容的新 schema。

### 验证与发布

在源码仓库中，构建本地镜像后运行 `python tests/docker/smoke.py`。测试使用随机 Compose 项目名和端口，创建临时卷及独立的模拟 producer，并在结束时仅清理该项目。用 `--image` 指定其他本地镜像。日常 push 和 PR 在测试矩阵通过后验证镜像。推送 `vX.Y.Z` 正式标签时才上传经过验证的 Linux amd64 镜像至 GHCR，并创建包含 Compose、离线镜像、源码包和 wheel 的 GitHub Release。发布需要仓库和包的写权限。
