# Iceberg / DuckLake vs v2.7 方案：架构对比与启发

**创建日期：** 2026-02-15
**关联文档：** `docs/production-upgrade-plan-v2-stateless.md`（v2.7）
**目的：** 对比 Apache Iceberg 和 DuckLake 的 Catalog 架构，识别可借鉴的设计模式，评估对当前方案的改进方向

---

## 一、三种方案的 Catalog 架构概览

| 维度 | **Apache Iceberg** | **DuckLake** | **v2.7（我们的方案）** |
|------|-------------------|-------------|---------------------|
| **Metadata 存储** | 对象存储上的 JSON/Avro 文件层级（metadata.json → manifest list → manifest → data files） | **SQL 数据库**（Postgres/MySQL/DuckDB/SQLite），20+ 张关系表 | MinIO 上的 **单个 catalog.json** |
| **Catalog 角色** | 仅存一个指针（pointer to latest metadata.json） | Catalog **就是** 元数据库本身 | catalog.json 即 source of truth |
| **并发控制** | 乐观并发：写新 metadata.json → 原子 swap 指针（check-and-put） | **SQL 数据库的 ACID 事务**（BEGIN/COMMIT 天然串行化） | ETag CAS（`If-Match`）+ 重试 |
| **冲突检测** | 指针 swap 失败 → 回到步骤 1 重新读取 | 数据库事务冲突（serialization failure）→ 重试 | 412 Conflict → 重新读取 → 重试 |
| **快照/版本** | 每个 metadata.json 包含完整快照历史 | `ducklake_snapshot` 表，单调递增 snapshot_id | catalog.json 内 `version` 字段 + ETag |
| **多表事务** | 不支持（单表级别） | **原生支持**（SQL 事务跨多表） | 不需要（只管 VIEW 定义） |
| **VIEW 支持** | 不是核心概念 | **一等公民**（`ducklake_view` 表） | VIEW 是唯一管理对象 |
| **变更传播** | 读者 refresh 时加载新 metadata 指针 | 所有 writer 共享同一 SQL DB | ETag 轮询 + 全量 reconcile |

---

## 二、Iceberg 的启发

### 2.1 "Write → Swap" 两阶段提交模型

Iceberg 的核心协议：

```
1. 基于当前 metadata V 创建新 metadata
2. 写入新文件 <V+1>-<uuid>.metadata.json
3. 请求 catalog swap 指针 V → V+1
   - 成功 → 提交完成
   - 失败 → 回到步骤 1
```

**对比我们**：我们的 CAS 流程（读 → 修改 → `If-Match` 写回）本质上是同一模型。Iceberg 写入新文件（不覆盖旧文件），而我们覆盖同一个 `catalog.json`。

**启发**：

- **不可变历史**：Iceberg 每次提交都产生新的 metadata.json 文件，旧版本不删除，天然支持 time travel。我们的 catalog.json 是覆盖写，**没有历史**。如果未来需要 catalog 变更审计或回滚，可以借鉴 Iceberg 的做法——每次 CAS 成功后保留旧版本（MinIO 开启版本控制或写 `catalog-v47.json` 归档）。
- **冲突解决更精细**：Iceberg 在回到步骤 1 时会做 **conflict resolution**（比如两个 writer 都是 append-only，可以 merge）。我们当前是简单重试（读取最新 → ApplyDDL → 再试），但 DDL 本身是幂等的（CREATE OR REPLACE），所以冲突后重试天然可以 merge。这一点我们实际上比 Iceberg 简单且正确。

### 2.2 Snapshot Isolation for Readers

Iceberg 的关键设计：读者在加载 metadata 后就 pin 住一个 snapshot，不受后续变更影响。

**对比我们**：我们的查询走本地 DuckDB VIEW，VIEW 定义在 reconcile 时原子切换（BEGIN/COMMIT）。正在执行的查询不会被中途 reconcile 打断，因为 DuckDB 事务隔离本身就提供了这个保证。**我们已经天然具备这个特性**。

### 2.3 Iceberg 的 Glue Catalog 乐观锁

Iceberg + AWS Glue 的实现：

> 每个表有一个 version id。获取表元数据时记录 version id。更新表时要求 version id 未变，版本不匹配则刷新元数据并检查是否有冲突，无冲突则重试。

这与我们的 ETag CAS 机制完全同构——ETag 就是 version id，`If-Match` 就是 check-and-put。**验证了我们的 CAS 方案在业界有成熟实践。**

---

## 三、DuckLake 的启发（更大的启发来源）

DuckLake 与我们的场景更相似——都是 DuckDB + 对象存储 + VIEW/元数据管理。

### 3.1 核心洞察："把 Catalog 放进 SQL 数据库"

DuckLake 的哲学：Iceberg 和 Delta Lake 设计时刻意避免依赖数据库，但最终还是被迫加了 catalog 服务（背后也是数据库）。既然数据库已经在栈里了，为什么不用它管所有元数据？

DuckLake 的 catalog 架构（核心表）：

```sql
ducklake_snapshot         -- 快照版本（单调递增 ID）
ducklake_snapshot_changes -- 快照变更记录（author, commit_message）
ducklake_view             -- VIEW 定义（含 begin_snapshot / end_snapshot）
ducklake_table            -- 表定义
ducklake_column           -- 列定义
ducklake_data_file        -- 数据文件引用
ducklake_metadata         -- key/value 配置
-- ...共 20+ 张表
```

每次数据操作都是一个 SQL 事务：

```sql
BEGIN TRANSACTION;
  INSERT INTO ducklake_data_file VALUES (...);
  INSERT INTO ducklake_table_stats VALUES (...);
  INSERT INTO ducklake_snapshot VALUES (...);
  INSERT INTO ducklake_snapshot_changes VALUES (...);
COMMIT;
```

**对比我们**：我们用一个 JSON 文件存所有 VIEW 定义。DuckLake 用一整套关系表。

### 3.2 启发——v2.7 可能的演进路径（Phase 3+）

| 维度 | 当前 v2.7 | DuckLake 启发的演进 |
|------|----------|-------------------|
| Catalog 存储 | MinIO 上的 catalog.json | **外部 SQL 数据库**（MySQL，DI 已有） |
| 并发控制 | S3 ETag CAS（依赖 MinIO 特有的 `If-Match`） | **SQL ACID 事务**（标准 MySQL/Postgres） |
| 变更检测 | HEAD 轮询 ETag | **SQL 轮询**（`SELECT MAX(version)` 或 binlog/notification） |
| 历史/审计 | 无 | `begin_snapshot`/`end_snapshot` 模型，天然 time travel |
| 可移植性 | 绑定 MinIO（标准 S3 不支持 `If-Match`） | 任何 ACID 数据库 |

**这是最大的启发**：DuckLake 证明了"用 SQL 数据库管 catalog"比"用对象存储文件管 catalog"更自然。而我们的架构中 **MySQL 已经存在**（DI 已经把 VIEW 定义保存在 MySQL 中），我们却绕过它去 MinIO 上自建了一套 CAS 协议。

具体来说，如果把 `catalog.json` 的内容搬到 MySQL 表里（类似 DuckLake 的 `ducklake_view` 表），那么：

- CAS 问题消失——MySQL 的 `BEGIN/COMMIT` 天然原子
- `If-Match` 依赖消失——不再绑定 MinIO 特性
- Q9（MinIO 是否支持 `If-Match`）不再是阻塞项
- Leader Election 备选方案也不需要了
- 变更通知可用 MySQL binlog → 比 HEAD 轮询更实时
- 审计 trail 天然在 MySQL 里（DI 已有的 VIEW 定义表可以直接作为 source of truth）

**trade-off**：

- 引入了对 MySQL 的强依赖（MySQL 挂了 → catalog 不可用）
- DuckLake 原文也承认：对象存储方案的元数据与数据同位（self-contained），SQL 数据库方案的元数据与数据分离（需额外保护 DB）
- 当前 v2.7 方案已经很接近落地，改架构成本高

### 3.3 DuckLake 的 VIEW 管理——`begin_snapshot`/`end_snapshot` 模型

```sql
CREATE TABLE ducklake_view (
    view_id BIGINT,
    begin_snapshot BIGINT,   -- VIEW 从哪个快照开始存在
    end_snapshot BIGINT,     -- VIEW 在哪个快照被删除（NULL = 当前有效）
    schema_id BIGINT,
    view_name VARCHAR,
    sql VARCHAR
);
```

**对比我们**：catalog.json 里 VIEW 只有当前状态，没有历史。DuckLake 的 `begin_snapshot`/`end_snapshot` 使得 time travel 成为可能（"昨天有哪些 VIEW？"）。

**启发**：Phase 3+ 可以给 catalog.json 加 `change_log` 数组或独立的变更日志文件，记录每次 DDL 的快照 ID + 操作类型 + 时间戳。不影响当前 reconcile 逻辑，但为审计和回滚提供基础。

### 3.4 DuckLake 的事务重试机制

```sql
SET ducklake_max_retry_count = 100;
SET ducklake_retry_wait_ms = 100;
SET ducklake_retry_backoff = 2;
```

DuckLake 支持可配置的重试次数、等待时间、退避因子。

**对比我们**：我们写死了 `retry < 3` 且无退避。

**启发**：CAS 重试应可配置，且加入指数退避。DDL 频率低时 3 次够用，但高并发 DDL 场景（批量创建 VIEW）可能需要更多重试。

### 3.5 DuckLake 的 Access Control

DuckLake 用数据库级权限（PostgreSQL 的 GRANT/REVOKE）控制 catalog 访问：superuser、writer、reader 三级角色，权限直接映射到 SQL 表的读写权限。

**对比我们**：我们用 AST 白名单 + JWT role claim 实现两级角色。

**启发**：DuckLake 的方案更优雅（利用已有的 DB 权限体系），但依赖外部 DB。我们的 AST 白名单更自包含。**当前方案足够，但如果未来 catalog 迁移到 MySQL，可以借鉴 DuckLake 的 DB 级权限模型简化审计层。**

### 3.6 DuckLake 的 Secret Management

DuckLake 使用 DuckDB Secret Manager 管理 S3 凭证：

```sql
CREATE OR REPLACE SECRET s3_ducklake_secret (
  TYPE s3,
  PROVIDER config,
  KEY_ID '<key>',
  SECRET '<secret>',
  REGION 'eu-north-1'
);
```

**对比我们**：v2.6 已经统一使用 `CREATE SECRET`，与 DuckLake 的最佳实践一致。**验证了我们的凭证管理方向正确。**

---

## 四、架构定位：三者的光谱

```
复杂度/能力 →

  Iceberg                    DuckLake                    v2.7
  ┌──────────────────┐      ┌──────────────────┐      ┌──────────────────┐
  │ 完整表格式        │      │ 完整 Lakehouse   │      │ VIEW Catalog     │
  │ 数据文件管理      │      │ 多表事务         │      │ 同步             │
  │ Schema 演化       │      │ Time Travel      │      │                  │
  │ 分区管理          │      │ Schema 演化      │      │                  │
  │ 统计信息          │      │ 压缩/清理        │      │                  │
  │ Manifest 层级     │      │ 数据文件管理     │      │                  │
  └──────────────────┘      └──────────────────┘      └──────────────────┘
  元数据：对象存储文件     元数据：SQL 数据库         元数据：单 JSON 文件
  并发：Catalog Swap       并发：SQL ACID             并发：S3 ETag CAS
  生态：广泛               生态：DuckDB 原生          生态：自建
```

**我们的方案处于最右侧**——复杂度最低，但也最专注。这是合理的：我们只需要管 VIEW 定义，不需要管数据文件、schema 演化、分区等。

---

## 五、可落地的借鉴项

| 编号 | 来源 | 借鉴点 | 适用阶段 | 影响 | 建议 | 状态 |
|------|------|--------|---------|------|------|------|
| **L1** | DuckLake | CAS 重试加指数退避 + 可配置参数 | **Phase 1** | 小 | `catalog_max_retry`、`catalog_retry_wait_ms`、`catalog_retry_backoff` 三个配置项 | **已应用 v2.15** |
| **L2** | Iceberg | 保留旧版 catalog（MinIO 版本控制或归档文件） | **Phase 1** | 小 | CAS 成功后 COPY 旧 ETag 到 `catalog-v{N}.json` 归档 | **已应用 v2.15** |
| **L3** | DuckLake | catalog.json 增加 `change_log` 字段记录 DDL 历史 | Phase 3 | 中 | 每次 CAS 在 `change_log` 追加 `{snapshot, action, view, timestamp, instance}` | 待定 |
| **L4** | DuckLake | **评估 catalog 从 MinIO JSON 迁移到 MySQL 表** | Phase 3-4 | **大** | 消除 CAS/If-Match 依赖，简化并发模型，利用已有 MySQL | 待定 |
| **L5** | DuckLake | VIEW 定义的 `begin_snapshot`/`end_snapshot` 语义 | Phase 4 | 中 | Time travel / catalog 回滚基础 | 待定 |
| **L6** | DuckLake | 若 catalog 迁移到 MySQL，用 DB 级权限简化审计层 | Phase 4 | 中 | 替代部分 AST 白名单逻辑 | 待定 |

---

## 六、核心结论

### 6.1 v2.7 方案的定位是正确的

我们处于 Iceberg 和 DuckLake 的中间地带——比 Iceberg 简单（只管 VIEW，不管数据文件），比 DuckLake 轻量（不需要外部 SQL 数据库）。对于 Phase 1 的目标（多实例 VIEW catalog 同步），catalog.json + CAS 是合适的复杂度。

### 6.2 最大的架构启发

DuckLake 的"SQL 数据库作为 catalog"是最值得关注的方向。考虑到 MySQL 已在架构中（DI 的 VIEW 备份），Phase 3+ 可以评估将 catalog 从 MinIO JSON 迁移到 MySQL。这会消除 v2.7 中 8 轮审核最反复纠结的问题——S3 CAS 协议的各种边界情况（If-Match 支持、Bootstrap If-None-Match、并发冲突、ETag 轮询延迟）。MySQL 的 ACID 事务天然解决所有这些问题。

### 6.3 Phase 1 不建议改

当前 v2.7 方案已经非常成熟（30 项修复，所有已知 CRITICAL/HIGH 已闭合），改架构的风险大于收益。建议 Phase 1 先落地，Phase 3 基于实际运行中的 CAS 冲突率和 MySQL 可用性评估是否迁移。

### 6.4 已验证的设计决策

以下 v2.7 的设计决策在 Iceberg/DuckLake 中得到了验证：

- **ETag CAS = Iceberg 的 Catalog Swap**——同构模型，业界成熟
- **DuckDB 事务隔离 = Iceberg 的 Snapshot Isolation**——天然具备
- **CREATE SECRET = DuckLake 的 Secret Management**——最佳实践一致
- **全量快照 Reconcile ≈ DuckLake 的 Snapshot-based 视图**——简洁正确
- **预验证 + CAS 两阶段 ≈ Iceberg 的 Write → Swap 两阶段**——同一范式

---

## 参考资料

- [DuckLake: SQL as a Lakehouse Format](https://ducklake.select/2025/05/27/ducklake-01/)
- [DuckLake Specification](https://ducklake.select/docs/stable/specification/tables/overview)
- [DuckLake GitHub](https://github.com/duckdb/ducklake)
- [Apache Iceberg Spec: Optimistic Concurrency](https://github.com/apache/iceberg/blob/main/format/spec.md)
- [DuckLake vs Iceberg: Modern Lakehouse Architecture 2025](https://sanj.dev/post/ducklake-iceberg-modern-lakehouse-architecture-2025)
- [Comparing DuckLake, Apache Iceberg, and Delta Lake](https://basicutils.com/learn/databases/ducklake-vs-apache-iceberg-vs-delta-lake)
- [Iceberg Catalogs 2025: Exploring Emerging Metadata Solutions](https://www.e6data.com/blog/iceberg-catalogs-2025-emerging-catalogs-modern-metadata-management)
- [Escaping Catalog Hell: A Guide to Iceberg, DuckDB & the Data Lakehouse](https://motherduck.com/videos/escaping-catalog-hell-a-guide-to-iceberg-duckdb-the-data-lakehouse/)
