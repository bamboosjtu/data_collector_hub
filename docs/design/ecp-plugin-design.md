# ECP 数据采集插件设计方案

> 状态：独立采集脚本已实现；DataHub 插件化设计待实施  
> 输入分析对象：`tmp/ecp_attach.py`（ECP2.0 公告附件下载 + 表格 CSV 脚本）  
> 适用项目：DataCollectorHub（自研数据采集工作台）  
> 目标：把 ECP 作为第二个数据源接入，同时保持 core 通用、plugin 隔离、数据可重放可审计。

## 1. 结论摘要

| 问题 | 结论 |
|---|---|
| 是否保存附件？ | **保存**，但只作为 artifact（原始证据/可重放输入），不作为业务表；内容寻址去重、独立目录、TTL/保留策略，不塞进 SQLite BLOB |
| 是否从附件提取表格？ | **提取，但分层、分阶段、可失败**：先保存原始附件，再抽取表格候选（raw table snapshot），最后映射到 canonical schema；提取失败不应导致公告入库失败 |
| 多个批次列名不同怎么办？ | **固定 canonical schema + 列映射层**，不要为每批动态加列；映射优先级：人工确认 > 精确别名 > 模糊匹配 > AI 建议 > `unknown_fields` |
| AI 用在哪？ | 只用于“表头→canonical 列”的映射建议与低置信度复核辅助；不直接用 AI 写库，不把完整附件上传给模型 |
| 插件形态？ | 第一阶段用 `plugin_handler` 在 DataHub 进程内采集，通过 core 新增的通用 `ingest_batch` 入口入库；connector 抽象完成后可切换为独立 collector |
| 对 core 的前置要求 | 通用 `connector` adapter 已落地（`core/connectors.py` 工厂 + 类型注册）；artifact store、plugin handler 的 `ingest_batch` 回调仍待补；三者都不是 ECP 专有逻辑 |

---

## 2. 对 `tmp/ecp_attach.py` 的分析

### 2.1 已验证的 ECP 协议链路

脚本实际走通了以下链路（注释中明确说明是实测结果）：

```text
公告 URL / 公告 ID
  └─ parse_input()                       (ecp_attach.py:116)
      └─ /index/getDoc (POST int)        (resolve_notice_id, :145)
          ├─ firstPageMenuId 校验（仅结果公告/候选人公示）
          ├─ firstPageDocId == num ? 用标题反查列表
          │    └─ /index/searchList (keyWord=完整标题)   (:187)
          └─ notice id
              ├─ /index/getNoticeWin (POST int)        (:145)
              │    └─ notice.TITLE / ORG_NAME / PUB_TIME / CONT
              └─ /index/downLoadWin?notice=<id> (GET)  (:203)
                   ├─ 正常 zip：多个 PDF + .sig
                   ├─ 22 字节空 zip：无附件，正文在 CONT HTML
                   └─ 非 zip：限流/接口变更
```

关键事实：

1. **列表页的 `PURPRJ_NOTICE_ID` 才是下载入口**；URL 的 `docId` 不是。传错不会报错，只会返回空 zip。
2. 没有公开的 docId→notice id 映射，脚本用“完整标题搜索 + `firstPageDocId` 对齐”反查。
3. 结果公告的正文 HTML 往往只有标题，中标人/金额在附件 PDF 里；但 `fileFlag=0` 的公告反过来只有 HTML 表格。
4. 公告不需要登录、cookie、动态签名；脚本只带 UA/Referer。
5. Zip 内文件名存在 UTF-8 本地头 + GBK 中央目录的混合编码；脚本用 `metadata_encoding` 依次尝试。
6. `.sig` 是电子签名，不是正文，脚本跳过。
7. 批量模式用 CSV 台账做到“成功即追加、重跑按 notice_id + 文件存在性跳过”，适合断点续跑。

### 2.2 现有脚本能直接复用的部分

| 能力 | 复用方式 |
|---|---|
| `parse_input` / `resolve_notice_id` / `lookup_id_by_title` | 抽到 `plugins/ecp/client.py`，保留重试与错误类型 |
| `fetch_zip` 空 zip 判定 | 保留为协议细节，输出结构化 `has_attachment` |
| `extract_members` 的 UTF-8/GBK 兼容与 `.sig` 过滤 | 保留；增加 zip bomb/大小限制 |
| `html_to_text` | 替换为真正的 HTML 表格解析，不再压成 tab 文本 |
| `run_batch` 的台账/断点思路 | 映射到 DataHub job + SQLite 状态，不直接使用 CSV 作为状态源 |
| 退避、jitter、限速 | 保留并纳入插件级 rate limiter |

### 2.3 现有脚本不能直接作为 DataHub 插件的原因

1. **它是 CLI，不是 job/状态模型**：退出码、stdout、CSV 台账无法直接映射到 `ingestion_jobs`、`fanout_items`、失败重试。
2. **它把附件 PDF 直接落盘**，没有内容寻址、去重、元数据表、保留期，也没有和 DataHub 的 artifact 生命周期关联。
3. **它只处理“公告→附件文件”**，不产出 TableBatch；附件里的表格没有被结构化。
4. 原脚本把“HTML 正文”压成文本；本次改造已改为只从 PDF 抽取表格 CSV，HTML-only 公告记 `no_attachment`。
5. **它没有 canonical schema 和列映射**；同一批中标结果公告的 PDF 表头可能不同。
6. **它没有多租户/插件边界**：ECP URL、栏目 ID、空 zip 规则应留在插件，不能进 core。
7. 2026-12 改造已补“最近 N 天列表发现 + 标题+日期命名”，但这仍是 CLI 能力，不等同于 DataHub 插件/job。

结论：把脚本当作**协议参考实现**，拆成 ECP plugin 的 client、attachment、extractor、mapping 四层；不要整体搬进 core 或 `normalizers.py`。

### 2.4 针对“定时采集所有中标结果公告”的需求差距

目标是：定时扫描“首页 > 招标采购 > 中标（成交）结果公告”和“推荐中标候选人公示”两个列表，逐条下载每条公告的附件 PDF，并按 `标题 _YYYY-MM-DD.pdf` 命名；PDF 内表格抽取为 CSV。当前脚本默认 `--menu both` 同时覆盖两个栏目。

| 需求 | 当前 `ecp_attach.py`（2026-12 改造后） | 结论 |
|---|---|---|
| 自动发现列表页所有公告 | 默认模式同时扫描结果公告与候选人公示两个栏目；`searchList(searchValue=栏目 ID)` 分页发现；`--menu result/candidate/both` 可限定 | 满足近 3 天发现 |
| 分页/增量/日期窗口 | `--days`（默认 3）；按 `noticePublishTime` 倒序，早于 since 即停止 | 满足 |
| 定时调度 | CLI 脚本，无 job/scheduler/插件 | **不满足** |
| 单条公告下载 zip 附件 | `resolve_target` + `fetch_zip` + `extract_members` 可用 | 满足 |
| 附件重命名为“标题+日期” | `attachment_stem()` 输出 `标题 _YYYY-MM-DD`；样例已验证 | 满足 |
| PDF 表格转 CSV | `pdfplumber` 抽取表格，输出 `<标题 _日期>.csv`；多表用 `_p{p}_t{t}.csv` | 本次已实现 |
| 非表格内容 | 不写 `.txt`，只保留表格 CSV | 满足 |
| 每条公告一个 PDF | 解压全部成员；单 PDF 正常，多 PDF 用 `_1`/`_2` | 部分满足 |
| 无附件时的行为 | 记 `no_attachment`，不写伪 PDF/文本，后续跳过 | 满足 |
| 断点续跑 | CSV 台账 + 文件存在性检查 | 满足（CLI 范围） |
| 限速/重试 | 1.2s + jitter、2 次重试 | 满足 |
| DataHub 入库/可查询 | 只落文件 + manifest/CSV，没有 TableBatch/业务表 | **不满足** |

2026-12-06 实际采集（最近 3 天，含两个栏目）：

- 当前已采集 211 条：中标采购公告 108 条、中标候选人公示 103 条。
- 167 条有表格结果（184 个 PDF、291 个 CSV，同表头多页已合并）；43 条无附件，1 条有 PDF 但无表格。
- 最近 3 天窗口重复运行 69 条全部跳过；`.sign` 等非 PDF 成员不保存。
- 文件按 `data/ecp_attachments/中标采购公告/`、`data/ecp_attachments/中标候选人公示/` 分目录，各自维护 `_ecp_batch.csv`。
- 表格抽取使用 `pdfplumber`；同表头连续页已合并，多表输出 `_p{page}_t{index}.csv`。

补充实测（2026-12-06）：

- 单条样例 URL 能成功下载 194 KB PDF；`getNoticeWin` 返回标题 `国网陕西电力2026年第五次服务授权联合公开谈判采购（三） 成交结果公告（六）`、发布时间 `2026-12-05 13:22:45`。改造后文件名已验证为 `...（六） _2026-12-05.pdf`。
- `POST /index/searchList` 的 `searchValue` 传栏目 ID 即可过滤栏目，不只是关键词：
  - `searchValue=2018060501171111`（中标/成交结果公告）→ `count=48289`，`firstPageMenuId` 全部匹配，`doctype=doci-win`
  - `searchValue=2018060501171107`（候选人公示）→ `count=34403`
  - 不传 `searchValue` → 全站 `count=160253`
- `index`/`size` 分页有效，`size=500` 实测可用；列表按 `noticePublishTime` 倒序（第 1 页 2026-12-05，第 500 页 2026-07 附近），因此增量可按“翻到早于 since 即停止”实现。
- 列表项直接包含 `id`（即 `PURPRJ_NOTICE_ID`）、`firstPageDocId`、`title`、`noticePublishTime`、`firstPageMenuId`、`doctype`；应优先使用 `id`，避免再走 docId→notice 的标题反查。

### 2.5 数据量与初始回补

按 2026-12-06 的列表统计：

```text
中标/成交结果公告：48,289 条
候选人公示：34,403 条
单条样例 PDF：约 194 KB
```

若只做结果公告，粗估附件量：

```text
48,289 × 200 KB ≈ 9.7 GB（仅 PDF；实际 PDF 可能更大）
```

再加候选人公示、重试、原始 zip、表格快照和备份，初始全量很容易到数十 GB。因此：

- 首次回补用 `--days` 只覆盖近期；历史回补需要额外的 `--since/--until` 或按月 ID 列表分段（当前脚本只默认最近 3 天）；
- 下载与抽取分离，失败可重试，不因单条附件失败阻塞全量；
- 附件按 sha256 去重；同一公告重复抓取不重复落盘；
- 存储配额/保留期先定，再跑全量；不要把 48k PDF 塞进 SQLite。

---

## 3. 与 DataCollectorHub 的映射

### 3.1 现有插件模型

DataHub 当前插件契约适合“声明 schema + 接受 TableBatch”的 producer：

```text
plugin.yaml: connector / commands / plans / normalizers / query_routes
tables.yaml: 表 schema / 主键 / write_mode / scope
plugin handler: 受 core 调用，但不直接写业务表
ingestion: 校验 TableBatch -> normalizer -> 写表
```

ECP 与 DCP 的差异：

| 维度 | DCP | ECP |
|---|---|---|
| 数据获取 | 外部 downloader-dcp 通过 `/sync` 拉取并回调 | ECP 插件直接调用 ECP HTTP API |
| 附件 | 无（或由 downloader 处理） | 公告 zip/PDF/HTML 表格是主要数据源 |
| 数据结构 | 上游已给出业务字段 | 需要从 PDF/HTML 表格抽取 |
| schema | 相对稳定 | 表头随公告/模板变化 |
| 合规 | 无登录、公开页面 | 公开页面，但仍需限速/尊重条款 |

因此 ECP 插件需要 **采集 + 抽取 + 映射**，比 DCP 多两层；但这三层都应封装在 `plugins/ecp/`，core 只提供通用能力。

### 3.2 需要补的通用 core 能力（前置项）

1. **Connector adapter（P2-1）**
   - `connector.type: ecp_http` 由插件注册/实现；core 不假设 `/sync`。
   - 或者第一阶段明确 ECP 使用 `trigger.type: plugin_handler`，不伪装成 downloader_sync；后续再接 adapter。

2. **Artifact store（通用文件对象存储）**
   - 配置 `DATAHUB_ARTIFACT_DIR`；按 `sha256` 内容寻址，metadata 入 SQLite。
   - 接口：`put(bytes) -> {sha256,uri,size}`、`open(sha256)`、`delete(sha256)`、`exists`。
   - 插件不得自行决定绝对路径；由 core 统一路径、配额、清理。

3. **Plugin ingestion sink**
   - 当前 `build_handler_context` 只给 store/plugins/clients；如果 ECP handler 直接 `store` 写表，会违反“插件不绕过 core”。
   - 在 context 增加 `ingest_batch(payload) -> result`（内部调用 `IngestionService.ingest_table_batch`），保持 HTTP 入库与插件入库同一套校验/幂等/写入逻辑。
   - 这是通用回调，不包含 ECP 逻辑；DCP 的 fan-out handler 也可逐步迁移。

4. **附件/表格抽取的通用元数据表**
   - 不建议把 artifact 二进制放 SQLite；core 或插件声明 `artifact` 元数据表即可。
   - 如果 ECP 的附件表是插件业务表，仍通过 `tables.yaml` 声明，由 core 建表/写入。

---

## 4. 是否保存附件？

### 4.1 结论

**保存原始附件，但保存为 artifact，不作为业务表。**

理由：

- **可审计**：中标结果公告的 PDF 是原始证据，后续争议/复核需要看到原件。
- **可重放**：表格抽取规则、canonical schema、映射版本变化后，可以从原始附件重新抽取，不需要重新打 ECP。
- **可去重**：同一公告重复抓取、多个 URL 指向同一附件，用 `sha256` 去重。
- **与业务分离**：附件不是“可查询业务数据”，不应进入 `/api/v1/...` 业务查询；只通过 admin/ops 按需下载。

### 4.2 存储方式

```text
$DATAHUB_ARTIFACT_DIR/
  ecp/
    ab/cd/abcdef...        # sha256 内容寻址（两级前缀避免单目录文件过多）
```

当前下载脚本先按栏目分目录（两类数据不混放）：

```text
data/ecp_attachments/
  中标采购公告/            # 2018060501171111
    _ecp_batch.csv
    *.pdf / *.csv / *.manifest.json
  中标候选人公示/          # 2018060501171107
    _ecp_batch.csv
    *.pdf / *.csv / *.manifest.json
```

数据库只存元数据：

```sql
ecp_attachment(
  attachment_sha256 TEXT PRIMARY KEY,
  notice_id TEXT NOT NULL,
  original_name TEXT,
  content_type TEXT,
  byte_size INTEGER NOT NULL,
  storage_uri TEXT NOT NULL,
  source_zip_sha256 TEXT,
  downloaded_at TEXT,
  extraction_status TEXT,   -- pending/extracted/partial/failed/unsupported
  error TEXT
)
```

要点：

- 同一 `sha256` 只落一次；`ecp_notice_attachment` 关联表允许多个公告引用同一附件。
- 文件名只用于展示；实际路径由 sha256 决定，避免路径穿越/重名。
- 保留策略：默认 180 天（可配 `DATAHUB_ECP_ATTACHMENT_RETENTION_DAYS`）；元数据保留更久；删除附件前记录 `deleted_at`，业务行保留 `source_attachment_sha256` 以便追溯。
- 备份：SQLite 备份不包含 artifact 目录；运维文档需单独说明 `DATAHUB_ARTIFACT_DIR` 的备份/恢复。
- 不把 PDF 放进 SQLite BLOB：会放大 WAL/备份、拖慢查询，且 sqlite 不是对象存储。

### 4.3 附件命名规范

目标文件名：

```text
<标题> _<YYYY-MM-DD>.pdf
例：国网陕西电力2026年第五次服务授权联合公开谈判采购（三） 成交结果公告（六） _2026-12-05.pdf
```

实现规则：

1. `title` 取 `notice.TITLE`；`publish_date` 取 `notice.PUB_TIME` 的日期部分；不要用文件下载时间。
2. 先做文件名清洗（去掉 `\\/:*?"<>|`、换行、首尾点/空格），保留中文全角括号和标题内空格。
3. 长度上限按平台调整（Windows 建议总路径 < 240 字符）；截断时保留日期后缀，不要把 `_YYYY-MM-DD.pdf` 截掉。
4. 同名冲突：优先加 notice_id 后缀（`标题 _2026-12-05_<notice_id>.pdf`），不要用无序 `_2` 破坏可追溯性。
5. 一个 zip 内有多个 PDF：默认按 `标题 _日期_1.pdf`、`_2.pdf` 命名并记录 `member_name`；如果业务确认每公告只有一个 PDF，可在配置中要求“只接受单 PDF，多 PDF 进人工复核”。
6. 无附件/HTML-only：不生成伪 `.pdf`，也不写 `.txt`；记录终态 `no_attachment` 并跳过后续重试。
7. `.sig`/`.sign` 等签名文件、目录、空成员跳过；只保存 PDF，文件名/路径不得来自 zip 内路径（避免路径穿越），只使用标题+日期+序号。

### 4.4 保存哪些、不保存哪些

| 类型 | 策略 |
|---|---|
| PDF 中标结果/候选人公示 | 保存原件 |
| ZIP 原始包 | 可选保存（`--keep-zip` 等价配置），默认只保存解压后的成员；保留 zip 便于排查编码问题 |
| `.sig` 电子签名 | 不保存（或只记录元数据）；不是正文 |
| HTML 正文 | 保存文本摘要 + `content_sha256`；原始 HTML 可作为 artifact 可选保存，用于表格重解析 |
| 空 zip/无附件公告 | 不落附件；记录 `no_content`/`html_only` 状态 |
| 扫描件/图片 PDF | 保存；抽取阶段标记 `needs_ocr`，不在下载阶段失败 |

---

## 5. 是否从附件提取表格？

### 5.1 结论

**应该提取，但不能“下载即认为结构化成功”。**

采用“三层数据”：

```text
L1 原始层：附件文件 + 原始 HTML + sha256（可重放）
L2 表格快照层：抽取出的 table（page/table_index/headers/rows/raw artifact）
L3 canonical 层：映射后的 ecp_bid_result 等业务表（可查询）
```

只有 L3 进入消费者查询 API；L1/L2 是审计/重处理输入。

### 5.2 分阶段抽取策略

当前脚本已实现的最小版本：PDF → `pdfplumber.extract_tables()` → 清洗空行/空列 → 表头识别（auto/first-row/none）→ 同表头连续页合并 → UTF-8 BOM CSV。HTML-only 公告不产出 CSV。

```text
附件类型识别
  ├─ PDF（文本型）  -> pdfplumber 抽表格/文本
  ├─ PDF（扫描型）  -> 标记 needs_ocr；可选 OCR 后重跑
  ├─ XLSX/CSV       -> openpyxl/pandas 读取
  ├─ DOCX           -> python-docx 读表格
  ├─ ZIP            -> 解压后按成员类型递归
  └─ HTML           -> lxml/pandas.read_html 解析 <table>
```

原则：

1. **先保存原始文件，再解析**；解析失败不回滚附件。
2. 每个抽取结果记录 `extractor`、版本、页/表序号、`row_count`、`confidence`、`raw_table_uri`。
3. 表格候选不直接写业务表；先进入 L2 快照，再由映射层决定 canonical 行。
4. 低置信度/无法识别的表格进入人工复核队列（`/ops` 或 admin API），不要静默丢弃。
5. 只对“结果公告/候选人公示”的表格做 canonical 化；其他栏目（招标公告等）只存附件/文本，不猜业务语义。
6. 附件中的图片/扫描件默认不做 OCR；OCR 作为独立可重试任务，避免下载任务被 CPU 拖死。

### 5.3 表格抽取的工程约束

- PDF 页数/解压大小/成员数量上限；zip bomb 防护；禁止路径穿越。
- 不执行宏、不解析可执行文件；只允许 PDF/XLSX/CSV/DOCX/图片白名单。
- 解析使用独立线程/进程池；DataHub 主线程只做调度。
- 同一附件 sha256 + extractor 版本 + 参数生成 `extraction_hash`，重复任务直接复用结果。
- 表格快照可以存为 artifact JSON（`headers`, `rows`, `page`, `table_index`），不要塞进 `unknown_fields`；业务表只存映射后的列 + `unknown_fields`。
- 当前脚本用 `pdfplumber`；项目可选依赖为 `ecp` extra（`uv sync --extra ecp`），也可直接 `pip install pdfplumber`。CSV 使用 UTF-8 BOM，便于 Excel 打开；非表格文本不落盘。

---

## 6. 多批次列名不同：canonical schema + 映射层

### 6.1 不要动态加列

ECP 公告表格的列名可能随模板变化：

```text
投标报价(元) / 中标金额（万元） / 报价金额 / 评标价
投标人 / 中标人 / 供应商名称 / 单位名称
```

如果每批都 `ALTER TABLE ADD COLUMN`：

- schema 爆炸，查询/索引不可控；
- 同一业务含义分散在多列；
- `tables.yaml` 版本失控；
- 消费者 API 不稳定。

正确做法：**固定 canonical schema，变化留在映射层。**

### 6.2 三层映射模型

```text
L2 表格快照
  headers: ["投标人", "投标报价(元)", "排名"]
  rows: [...]
        │
        ▼
映射层（mapping）
  source_header -> canonical_column + confidence + method + version
        │
        ▼
L3 canonical 行
  bidder_name, bid_amount, currency, rank, unknown_fields
```

映射表：

```sql
ecp_column_mapping(
  mapping_id TEXT PRIMARY KEY,
  header_fingerprint TEXT NOT NULL,   -- 排序后的规范化表头 hash
  source_header TEXT NOT NULL,
  target_column TEXT NOT NULL,
  confidence REAL NOT NULL,
  method TEXT NOT NULL,               -- exact/alias/fuzzy/ai/human
  mapping_version INTEGER NOT NULL,
  approved_by TEXT,
  approved_at TEXT,
  created_at TEXT,
  UNIQUE(header_fingerprint, source_header, mapping_version)
)
```

规则：

- 同一 `header_fingerprint` 下，已人工确认的映射优先复用。
- 新批次表头集合变化 → 生成新的 `header_fingerprint`，不修改旧映射；旧批次可重放。
- 映射结果写入业务行：`mapping_version`、`mapping_confidence`，便于追溯“这行是按哪版映射来的”。
- 无法映射的列放 `unknown_fields`（表必须声明 JSON overflow），不要拒绝整行；缺失 canonical 必填列则标记 `mapping_status=partial`。
- 同一 source header 映射到两个 canonical target：冲突，进入人工复核；禁止自动二选一。
- canonical 新增列属于 schema 变更：修改 `tables.yaml`、升版本、走 P2-3 的迁移，不允许 AI 自动扩 schema。

### 6.3 映射优先级

```text
1. 人工确认（human，最高）
2. 精确匹配（header 完全等于 canonical 名称/别名）
3. 规范化匹配（全半角、空格、单位、标点、括号）
4. 同义词/单位别名（plugin.yaml 的 column_aliases）
5. 模糊匹配（rapidfuzz，>= 0.90 自动候选；0.70~0.90 待复核）
6. AI 建议（仅对仍未映射的表头）
7. 未映射 -> unknown_fields / 人工队列
```

示例别名（插件配置，不是 core）：

```yaml
column_aliases:
  bidder_name: [投标人, 中标人, 中标单位, 供应商名称, 单位名称]
  bid_amount: [投标报价, 中标金额, 报价金额, 评标价, 投标总价]
  rank: [排名, 名次, 排序]
```

注意：金额字段要保留原始文本/单位，canonical 只存 `bid_amount`（数值）+ `currency` + `amount_unit`（若需要）；不要在不同单位之间静默换算。

### 6.4 AI 辅助列映射

AI 只做“建议”，不做最终事实：

```text
输入：
  canonical schema（列名、类型、描述、是否必填）
  公告类型/标题（可选）
  该表的 source headers
  每列 1~3 个脱敏样例值
输出（严格 JSON）：
  {
    "mappings": [
      {"source": "投标报价(元)", "target": "bid_amount", "confidence": 0.93, "reason": "金额+单位"}
    ],
    "unmapped": ["备注"],
    "conflicts": []
  }
```

约束：

- **不发送完整附件/整表**，只发 header + 少量样例；敏感字段先掩码。
- 输出必须通过 JSON Schema + 业务校验：target 必须存在、类型兼容、无重复 target、金额/单位可解析。
- 置信度阈值：`>=0.90` 自动应用但记录 `method=ai`；`0.70~0.90` 进人工复核；`<0.70` 不应用。
- 金额/中标人等关键字段默认要求人工确认（即使 AI 高置信）。
- 缓存键：`header_fingerprint + canonical_version + model + prompt_version`；同一表头不重复调用。
- 审计：保存模型、prompt 版本、输入 hash、原始输出、最终人工修改。
- 降级：AI 不可用时只走 deterministic/fuzzy，不阻塞采集；未映射列进 `unknown_fields`。
- 供应商选择：优先本地/企业内模型；若用外部 API，需确认公告数据的合规与脱敏策略。

### 6.5 为什么 AI 不用于“抽取”

- 抽取是确定性问题（PDF 表格结构/单元格边界），应使用 `pdfplumber`/`openpyxl` 等可复现工具。
- AI 直接读 PDF 容易产生幻觉数值，且成本高、不可审计。
- AI 的价值在“语义对齐”（列名/单位/同义词），不在“从像素猜数字”。
- 如果 PDF 没有文本层，先 OCR，再走确定性抽取 + 人工复核；不要让 LLM 直接生成金额。

---

## 7. 数据模型建议

### 7.1 业务表

```text
ecp_notice
  notice_id (PK)
  title, purchaser, agency, publish_time, notice_type
  url, content_text, content_sha256
  attachment_count, has_attachment, fetched_at

ecp_attachment
  attachment_sha256 (PK)
  notice_id (index)
  original_name, content_type, byte_size, storage_uri
  extraction_status, extract_error, downloaded_at

ecp_attachment_table
  table_id (PK)
  attachment_sha256 (index)
  page_no, table_index
  header_fingerprint, row_count
  raw_table_uri            -- L2 artifact JSON
  extractor, extractor_version, confidence
  mapping_version, mapping_status
  created_at

ecp_bid_result
  notice_id + package_code + bidder_name + rank (PK/unique)
  bid_amount, currency, amount_unit
  result_type              -- candidate/winner
  source_attachment_sha256, source_table_id, source_row_index
  mapping_version, mapping_confidence
  unknown_fields           -- json
```

- `ecp_attachment.storage_uri` 指向 artifact store，不存二进制。
- `ecp_attachment_table.raw_table_uri` 指向 L2 JSON artifact，不把整表塞 DB。
- `ecp_bid_result` 是唯一对消费者开放的 canonical 表；`unknown_fields` 保留未映射列。
- 所有表 `write_mode` 由 `tables.yaml` 声明；`ecp_notice` upsert；`ecp_attachment` upsert；`ecp_attachment_table` upsert；`ecp_bid_result` 可按 `(notice_id, package_code, bidder_name, rank)` upsert 或 `replace_scope`（按 notice_id）。

### 7.2 查询路由

```text
GET /api/v1/ecp/notices?noticeId=&publishDate=&purchaser=
GET /api/v1/ecp/bid-results?noticeId=&bidderName=&resultType=
GET /api/v1/ecp/attachments?noticeId=        (admin/审计用途)
```

附件文件下载不要直接暴露业务 API；通过 admin 的受控下载接口或 `/ops`，避免把原始 PDF 当公共数据。

---

## 8. 插件目录与命令设计

```text
plugins/ecp/
  plugin.yaml
  tables.yaml
  client.py              # ECP HTTP client（从 ecp_attach.py 抽取）
  collector.py           # 公告解析/HTML 表格/附件调度
  attachments.py         # zip 解包、artifact 写入、元数据
  extractors/
    pdf.py               # pdfplumber 表格/文本
    office.py            # xlsx/csv/docx
    html.py              # HTML table
  mapping.py             # deterministic/fuzzy/AI 映射
  normalizers.py         # 把抽取结果转 TableBatch
  query.yaml?            # 或 plugin.yaml query_routes
```

### 8.1 命令

| 命令 | 类型 | 说明 |
|---|---|---|
| `refresh_ecp_notice` | plugin_handler | 单公告：notice + attachment 元数据 + 表格抽取 + canonical 入库 |
| `refresh_ecp_notices_window` | plugin_handler + fan-out | 按栏目/日期窗口扫描列表（结果公告 + 候选人公示），按 notice fan-out |
| `extract_ecp_attachment_tables` | plugin_handler | 对已保存但未抽取的附件重跑抽取（可重试） |
| `remap_ecp_tables` | plugin_handler/admin | 对指定 header fingerprint 重跑映射/应用人工映射 |
| `cleanup_ecp_artifacts` | scheduled | 按 TTL 清理附件文件 |

列表发现必须使用 `/index/searchList` 的栏目过滤，而不是标题关键词：

```text
POST /index/searchList
{
  "index": 1,              # 从 1 开始
  "size": 500,             # 实测可用
  "searchValue": "2018060501171111",  # 栏目 ID；结果公告
  "keyWord": ""
}
→ { searchList: [{id, title, noticePublishTime, firstPageMenuId, doctype, ...}], count }
```

发现流程：

1. `searchValue = MENU_WIN_RESULT`（及可选的 `MENU_WIN_CANDIDATE`），`keyWord=""`。
2. 按 `index` 分页；每页 `size=500`；按 `noticePublishTime` 倒序。
3. 过滤 `firstPageMenuId in SUPPORTED_MENUS` 且 `doctype == doci-win`。
4. 当日志日期早于 `since` 时停止（增量）；`--since` 为空则从最新往历史回溯。
5. 直接使用列表项的 `id` 作为 notice id，不要再走 docId→标题反查。
6. 对每个 notice 建 fan-out item；已下载/已入库的 notice 按 notice_id 跳过。

### 8.2 单公告流程

```text
0. 列表发现：searchList(searchValue=menu, index/size)，取 id + noticePublishTime；按 since 停止
1. 单个 notice：可直接用列表 id，跳过 docId→notice 反查
2. getNoticeWin -> notice 元数据 + CONT
3. downLoadWin -> zip
   ├─ 空 zip/无附件 -> 解析 CONT HTML 表格 -> L2
   └─ 有附件 -> 安全解包 -> artifact store -> ecp_attachment
4. 对每个附件异步抽取 -> L2 表格快照
5. 对 L2 表头做 canonical 映射（缓存/人工/AI）
6. 生成 TableBatch：
   - ecp_notice 1 行
   - ecp_attachment N 行
   - ecp_attachment_table N 行
   - ecp_bid_result M 行
7. ctx.ingest_batch(payload)  # core 校验/幂等/写入
8. 更新 job result（notice_id、附件数、表格数、映射置信度）
```

幂等键：

```text
message_id  = ecp:notice:<notice_id>:<content_sha256>
idempotency_key = ecp:notice:<notice_id>:<notice_version>
payload_hash = sha256(canonical tables payload)
```

附件重复用 `sha256` 去重；表格快照用 `attachment_sha + extractor_version + params` 去重。

### 8.3 Fan-out

- 列表发现阶段产生 notice 列表；按 notice 创建 `fanout_items`。
- `max_concurrency` 建议 1~2（ECP 对频率敏感），`cooldown_seconds` >= 1.2s。
- 熔断阈值沿用 core；ECP 的 transient 关键字（timeout/429/5xx）放 `plugin.yaml`。
- 附件抽取与下载分开：下载子任务成功即入库；抽取失败单独 retry，不把整条公告判失败。

---

## 9. 失败、重试与幂等

| 场景 | 处理 |
|---|---|
| 空 zip/无附件但有 HTML | 成功入库 `html_only`，不重试 |
| 空 zip 且 CONT 也为空 | 记 `no_content`，job 成功但 result 标记 no_content（避免无限重试） |
| 附件下载 429/5xx/timeout | 插件声明 transient，退避重试；超过阈值 failed |
| zip 损坏/编码异常 | 保存原始 zip（若可），attachment 标记 failed，单独重试 |
| PDF 无文本层 | extraction_status=needs_ocr；不阻塞公告入库 |
| 表格抽取失败 | L2 无结果，attachment 标记 failed；announcement 成功 |
| 列映射低置信 | canonical 行 `mapping_status=needs_review`；不自动写关键金额 |
| 重复公告/附件 | sha256/notice_id 幂等，重复返回 duplicate_accepted |

---

## 10. 安全与合规

- ECP 是公开页面；仍需遵守 robots/服务条款，限速、合理 UA，不绕过风控。
- 不引入登录/Cookie/加密协议逻辑；如未来需要登录，视为上游 collector，不放进 core。
- Zip/PDF 安全：大小/页数/解压比上限，路径穿越防护，只允许白名单类型，不执行宏。
- AI：只发 header + 脱敏样例；记录供应商/模型/地区；敏感公告优先本地模型。
- 附件访问：仅 admin/ops；业务查询 API 不返回 PDF；下载接口做审计。
- 保留期：默认 180 天，可配置；删除前记录审计；DB 元数据保留。

---

## 11. 分阶段实施

| 阶段 | 内容 | 验收 |
|---|---|---|
| Phase 0 | core：connector adapter（已完成）、schema 迁移增强（已完成）、artifact store、`ingest_batch` context | DCP 不受影响；ECP 可用 fake adapter |
| Phase 1 | ECP client + `searchList` 栏目分页/日期窗口 + notice/HTML 表格 | 能发现并入库指定栏目公告；不重复发现 |
| Phase 2 | 附件 zip/artifact + `ecp_attachment` + `标题 _日期.pdf` 命名 + 保留策略 | 重复抓取不重复落文件；文件名符合规范；可下载/审计 |
| Phase 3 | PDF/Office/HTML 表格抽取 + L2 快照 | 文本型 PDF 表格抽取成功率/失败可观测 |
| Phase 4 | deterministic + fuzzy 列映射 + canonical `ecp_bid_result` | 多批次表头差异可查询，未知列进 unknown_fields |
| Phase 5 | AI 映射建议 + 人工复核 + 映射版本 | 低置信不自动写；AI 可关闭 |
| Phase 6 | 计划任务/ops 面板/清理/压测 | 日更、可恢复、有指标 |

## 12. 需要产品/业务确认的问题

1. ECP 公告类型范围：只做结果/候选人，还是也做招标/变更？不同栏目接口不同。
2. 附件保留期限与合规要求；是否允许把 PDF/表格发送给外部 AI。
3. canonical 字段是否覆盖所有结果公告模板；金额单位/币种规则。
4. 中标人/投标人是否可能重名，业务主键如何定义。
5. 扫描件是否需要 OCR；OCR 质量由谁验收。
6. 表格抽取/映射错误的人工复核负责人和 SLA。

---

## 13. 最终建议

1. **附件要存**，但作为 artifact，内容寻址 + TTL + 独立备份，不进业务表/SQLite BLOB。
2. **表格要抽**，但走 L1→L2→L3 分层，抽取失败不阻塞公告入库，低置信进入复核。
3. **列名差异用 canonical schema + mapping**，不要动态加列；未映射进 `unknown_fields`。
4. **AI 只做映射建议**，不直接读 PDF/写库；必须有人工阈值、审计和降级路径。
5. **先补 core 的 connector/artifact/ingest 三个通用能力**，再实现 ECP 插件；否则 ECP 会重演 DCP 的 core 泄漏。
