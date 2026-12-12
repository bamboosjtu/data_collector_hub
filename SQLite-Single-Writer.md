# SQLite 并发与写入模型

DataHub 使用单文件 SQLite。所有业务写入由同一个 DB 文件串行化；本文描述当前实现和已知边界。

## 1. 连接

`DataHubStore.connect()` 每次操作创建独立连接：

```text
PRAGMA busy_timeout = 30000
PRAGMA synchronous = NORMAL
```

`init_schema()` 额外设置：

```text
PRAGMA journal_mode = WAL
```

- WAL 允许读和写并行。
- `synchronous=NORMAL` 在 WAL 下避免每次提交 fsync；应用崩溃不损坏数据库，OS/断电可能丢失最近事务。
- `busy_timeout=30s` 让并发写等待而不是立即 `database is locked`。
- 连接用完即关；不使用跨请求长连接。

## 2. 事务边界

### 2.1 入库

`POST /ingestion/v1/table-batches`：

```text
BEGIN IMMEDIATE
  message/idempotency/payload_hash 检查
  schema/scope/normalizer 校验
  upsert / replace_scope / append
  ingestion_messages + table_writes + job 计数
COMMIT
```

整个批次一个事务；中途失败回滚业务写入。失败消息由独立连接记录，保证审计可见。

### 2.2 fan-out tick

- 每个 tick 的 item **终态更新**（succeeded/failed）缓冲后一次 `executemany` 提交。
- 统计前先 flush，保证 `get_fanout_stats` 读到最新状态。
- submission/retry 即时提交，避免把外部 HTTP 调用包进长事务。
- run 租约、连续失败和熔断分别提交。关闭时在同一短事务中检查租约和剩余工作，写入 run、父 job 和当前 attempt 的终态。
- 手工重试在同一事务内登记待重试项、重开 run 与父任务。调度器按可用容量认领，绑定新 attempt 后再发出请求。

### 2.3 计划 run

- run 创建和续跑使用 `BEGIN IMMEDIATE` 检查同一计划的执行互斥。创建事务同时插入全部步骤和预期步骤数。
- step 状态/run 心跳逐步提交；长步骤轮询时刷新 `updated_at`。

## 3. 并发入口

| 入口 | 并发模型 |
|---|---|
| HTTP 入库 | `asyncio` + `DATAHUB_INGEST_WORKERS` 限制的 ThreadPoolExecutor |
| HTTP 查询 | 独立读连接，WAL 下与写并行 |
| status poller | 单后台线程 |
| fan-out scheduler | 单后台线程 + run 租约 |
| collection scheduler | 单后台线程 |
| CLI/脚本 | 独立进程/连接 |

`DATAHUB_INGEST_WORKERS` 默认 2，避免默认线程池无界排队。

## 4. 已知边界

- SQLite 只有一个写者；高并发写会排队。
- 应用层写队列未实现；当前依靠 `BEGIN IMMEDIATE` + busy timeout。
- 单实例假设：计划 scheduler 和多实例并发 run 依赖同一 DB 的写锁；多实例部署需要外部协调。
- `synchronous=NORMAL` 不保证 OS/断电时最后几个事务不丢；需要更强持久性时改为 `FULL`。
- 大事务会阻塞其他写者；入库批次应控制在合理大小（HTTP 上限 64MB）。

## 5. 运维建议

- 备份用 `scripts/backup_sqlite.py`（在线 backup + integrity_check）。
- 不要把 DB 放在网络文件系统。
- 写入压力升高时优先降低 producer 并发/批次大小，再考虑写队列。
- 监控 `database is locked`、入库延迟和 fan-out tick 延迟。
