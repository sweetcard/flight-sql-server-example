# Flight SQL Server 生产级升级方案 v2：无状态计算架构

**创建日期：** 2026-02-14
**最后更新：** 2026-02-15（v2.18 第十八次审核修订）
**基于分支：** `duckdb_v1.4.4_gizmosql_arrow23`
**前置文档：** `docs/production-upgrade-plan.md`（通用分析，保留作为参考）
**目标场景：** Parquet on MinIO + DuckDB 无状态计算 + Flight SQL 协议接入
**审核状态：** 5 维专家审核 + 18 轮修订 + Iceberg/DuckLake 架构借鉴完成（v2.18）；架构设计已收敛，**需先验证 Q9（MinIO If-Match 支持）后方可启动 Phase 1 实现**

---

## 〇、专家审核摘要

### 审核维度与结论

本方案经过 5 个维度的专家审核，共发现约 50 项问题，按严重度分类如下：

| 维度 | 审核专家 | CRITICAL | HIGH | MEDIUM | LOW |
|------|---------|----------|------|--------|-----|
| DuckDB/OLAP 引擎 | DuckDB 专家 | 1 | 4 | 3 | 2 |
| 分布式系统 | 分布式系统专家 | 2 | 2 | 3 | 2 |
| K8s/基础设施 | K8s 专家 | 1 | 4 | 3 | 3 |
| 安全架构 | 安全架构师 | 2 | 3 | 3 | 2 |
| Flight SQL 协议 | 协议专家 | 1 | 1 | 3 | 2 |
| **合计** | | **7** | **14** | **15** | **11** |

### CRITICAL 问题清单（必须在生产上线前解决）

| 编号 | 问题 | 来源 | 影响 | v2.1 修复方案 |
|------|------|------|------|-------------|
| **RC-01** | `fs::absolute(":memory:")` 将 `:memory:` 变为 `/cwd/:memory:` | DuckDB + 协议 | 内存模式完全不可用 | `flight_sql_library.cpp:270`：对 `:memory:` 跳过 `fs::absolute()` |
| **RC-02** | Catalog 写入非原子 | 分布式系统 | 实例间 catalog 不一致 | **真正单对象**：`catalog.json`（JSON），用 S3 ETag 做变更检测，移除独立 `version` 文件 |
| **RC-03** | DDL 本地执行后持久化失败导致不一致 | 分布式系统 | 执行实例有 VIEW 但集群同步不到 | **Catalog-first CAS**：先 CAS 写入 MinIO，成功后才本地 reconcile。无需回滚逻辑 |
| **RC-04** | 任意 SQL 执行无限制 | 安全 | 数据越权读取 | **Phase 1 AST 白名单**：DuckDB Parser 解析 SQL AST，仅允许 SELECT FROM 注册 VIEW |
| **RC-05** | S3 凭证通过 `duckdb_settings()` 泄露 | 安全 | 凭证泄露 | **Phase 1 Secret Manager**：DuckDB Secret Manager 替代 SET 注入 + AST 白名单双重保护 |
| **RC-06** | 新 Pod catalog 未加载即接收流量 | K8s | 空结果 | `/ready` 基于 4 条件 `IsReady()`（sync 存活 + 首次同步完成 + 未降级 + 心跳 < sync_interval × 6） |
| **RC-07** | Catalog 同步与用户查询事务冲突 | 协议 | 查询失败 | 独立 Connection + reconcile（CREATE OR REPLACE + DROP 缺失 VIEW） |

### HIGH 问题清单

| 编号 | 问题 | 来源 | 修复要点 |
|------|------|------|---------|
| **RH-01** | 性能估算偏乐观 5-10x（远程 Parquet over S3 的网络延迟未充分考虑） | DuckDB | 第七节性能模型下调，增加网络延迟因子 |
| **RH-02** | Extension `LOAD` 在无 `INSTALL` 的新容器中会失败 | DuckDB | Dockerfile 中预安装扩展，或使用 `INSTALL ... FROM 'path'` |
| **RH-03** | `INIT_SQL_COMMANDS` 不支持 `${VAR}` 环境变量替换 | DuckDB | Phase 1（P1-02）：Secret Manager + 环境变量替换同期实现 |
| **RH-04** | `READONLY` 模式与 catalog 同步（DDL 执行）互斥 | DuckDB | 移除 READONLY 依赖，改用 SQL 审计层实现读保护 |
| **RH-05** | S3 乐观并发控制（OCC）在标准 S3 协议上无法实现 | 分布式 | MinIO 支持 `If-Match` / `If-None-Match` 条件写入；标准 S3 需改用 DynamoDB 做分布式锁或 leader election |
| **RH-06** | CPU-only HPA 不适合 OLAP（瓶颈通常是内存和 IO） | K8s | 增加自定义 metrics（活跃查询数、MinIO 请求延迟）作为 HPA 指标 |
| **RH-07** | exec probe 开销大且 password 暴露在进程列表 | K8s | 改为 gRPC health check（`grpc_health_v1.Health`）或 HTTP `/healthz` 端点 |
| **RH-08** | 未定义 PodDisruptionBudget | K8s | 添加 PDB `minAvailable: 2`（3 副本场景）防止滚动更新/驱逐导致可用实例不足 |
| **RH-09** | 未定义 Pod 反亲和规则 | K8s | 添加 `podAntiAffinity` 确保实例分布在不同节点 |
| **RH-10** | DDL 无访问控制，任何认证用户可 CREATE/DROP VIEW | 安全 | 区分只读用户和管理员角色（至少两级：query / admin） |
| **RH-11** | JWT SECRET_KEY 全实例共享且无轮转机制 | 安全 | Phase 4 中 P4-06 已规划，但需在 Phase 2 加入密钥通过 K8s Secret 统一管理 |
| **RH-12** | 认证限流是 per-instance 而非 cluster-wide | 安全 | 单实例限流已有价值，集群级限流可通过 Redis 计数器在 Phase 3 实现 |
| **RH-13** | Catalog 同步线程无存活监控 | 分布式 | 添加 watchdog：同步线程死亡时标记实例为 not-ready |
| **RH-14** | 无外部访问路径定义（Ingress / Gateway） | K8s | 添加 gRPC-compatible Ingress 配置（如 nginx-ingress with `backend-protocol: GRPC`） |

---

## 一、场景定义

### 1.1 核心约束

- **存储层**：所有业务数据以 Parquet 文件存储在 MinIO（S3 兼容协议）中
- **计算层**：DuckDB 以内存模式运行，通过 VIEW 定义映射 MinIO 上的 Parquet 文件
- **接入层**：Flight SQL Server 提供 gRPC 协议的查询服务
- **数据写入**：由外部 Java DI 服务（Spring Boot，长期运行）完成 Parquet 生成并写入 MinIO
- **DDL 管理**：DI 通过 JDBC 连接 Flight SQL 执行 `CREATE VIEW` 等 DDL，VIEW 定义同时保存在 MySQL 中

### 1.2 当前数据流

```
┌──────────────┐
│  外部数据源   │
└──────┬───────┘
       ↓
┌──────────────┐      Parquet 文件      ┌──────────────┐
│              │ ──────────────────────→ │    MinIO      │
│   Java DI    │                        │  s3://warehouse/
│ (Spring Boot)│      JDBC              └──────────────┘
│              │ ──────────────────────→ Flight SQL Server
│              │   CREATE VIEW ...        (执行 DDL)
│              │
│              │      VIEW 元数据       ┌──────────────┐
│              │ ──────────────────────→ │    MySQL      │
└──────────────┘                        │  (定义备份)   │
                                        └──────────────┘
```

**关键洞察**：DI 已经通过 JDBC 将 `CREATE VIEW` 发送给 Flight SQL。Flight SQL 是 DDL 的直接接收者，理应自行管理 catalog 传播，而非依赖外部系统反向同步。

### 1.3 代码级前置条件

> **⚠ RC-01 阻塞项**：当前 `flight_sql_library.cpp:270` 对数据库路径调用 `fs::absolute(database_filename)`，会将 `:memory:` 转换为 `/当前目录/:memory:`，导致 DuckDB 创建一个名为 `:memory:` 的物理文件而非内存数据库。这是整个无状态架构的阻塞项，必须首先修复：
>
> ```cpp
> // 修复前（当前代码）
> database_filename = fs::absolute(database_filename);  // ":memory:" → "/cwd/:memory:"
>
> // 修复后
> if (database_filename != ":memory:") {
>     database_filename = fs::absolute(database_filename);
> }
> ```

### 1.4 架构本质

```
传统架构：  Client → Flight SQL → DuckDB → 本地 .duckdb 文件（有状态，文件锁）
新架构：    Client → Flight SQL → DuckDB → MinIO/S3（无状态，无文件锁）
```

DuckDB 从"有状态数据库"变为"无状态 Parquet 查询引擎"。这一转变消除了原方案中最困难的两个问题：水平扩展和读写分离。

### 1.5 典型 VIEW 定义示例

```sql
-- MinIO 连接配置（通过 INIT_SQL_COMMANDS 注入，使用 Secret Manager）
CREATE SECRET minio_secret (
    TYPE S3,
    KEY_ID '${MINIO_ACCESS_KEY}',
    SECRET '${MINIO_SECRET_KEY}',
    ENDPOINT 'minio.internal:9000',
    USE_SSL false,
    URL_STYLE 'path'
);

-- VIEW 映射 Parquet 文件
CREATE VIEW orders AS
    SELECT * FROM read_parquet('s3://warehouse/orders/**/*.parquet', hive_partitioning=true);

CREATE VIEW customers AS
    SELECT * FROM read_parquet('s3://warehouse/customers/*.parquet');

CREATE VIEW lineitem AS
    SELECT * FROM read_parquet('s3://warehouse/lineitem/**/*.parquet', hive_partitioning=true);
```

---

## 二、架构优势分析

### 2.1 与原方案对比

| 问题 | 原方案（本地 .duckdb） | 新方案（Parquet on MinIO） |
|------|----------------------|--------------------------|
| **水平扩展** | 架构级缺失，需读写分离 + rsync | **天然支持**，无状态多副本 |
| **文件锁** | DuckDB 文件锁互斥，只能单实例 | **不存在**，无本地数据文件 |
| **读写分离** | 需要 READONLY 副本 + 数据同步 | **不需要**，写入不经过 Flight SQL |
| **实例故障恢复** | 需要恢复数据库文件 | **秒级恢复**，新实例启动即可用 |
| **数据一致性** | 单写者保证 | Parquet 不可变，天然一致 |
| **查询缓存** | 困难（数据可变，缓存失效复杂） | **高效**，Parquet 不可变，缓存命中率高 |
| **容量扩展** | 受限于单机磁盘 | MinIO 独立扩展，计算存储分离 |

### 2.2 新增关注点

| 关注点 | 描述 | 严重度 |
|--------|------|--------|
| **VIEW catalog 同步** | 多实例间 VIEW 定义需保持一致 | **HIGH** |
| **MinIO 网络延迟** | 远程读取 vs 本地磁盘，查询延迟增加 | **MEDIUM** |
| **MinIO 吞吐瓶颈** | 大扫描查询拉取大量数据 | **MEDIUM** |
| **DuckDB 内存压力** | 远程 Parquet 元数据/数据缓存占用 | **MEDIUM** |
| **MinIO 凭证管理** | S3 access key 需安全分发到各实例 | **HIGH** |
| **Parquet 文件组织** | 分区策略直接影响查询裁剪效果 | **MEDIUM** |
| **SQL 执行权限控制** | 用户可绕过 VIEW 直接访问 S3 数据（RC-04） | **CRITICAL** |
| **凭证泄露风险** | S3 凭证可通过 `duckdb_settings()` 查询（RC-05） | **CRITICAL** |
| **DDL 访问控制** | 任何认证用户可执行 DDL 修改 VIEW（RH-10） | **HIGH** |
| **Catalog 写入原子性** | 双对象写入 MinIO 存在一致性窗口（RC-02） | **CRITICAL** |

---

## 三、目标架构

### 3.1 整体拓扑

```
  ┌──────────────┐
  │   Java DI    │ ── Parquet 文件 ──→ MinIO s3://warehouse/orders/...
  │ (Spring Boot)│
  └──────┬───────┘
         │ JDBC (CREATE VIEW / DROP VIEW)
         ↓
  ┌──────────────────────────┐
  │  K8s Service (ClusterIP)  │     ← L4 负载均衡，零额外组件
  │  flight-sql-server:31337  │     ← DI 和业务客户端共用入口
  └─────┬────────┬────────┬───┘
        │        │        │
  ┌─────┘        │        └─────┐
  ↓              ↓              ↓
┌────────────┐  ┌────────────┐  ┌────────────┐
│ Flight     │  │ Flight     │  │ Flight     │
│ SQL #1     │  │ SQL #2     │  │ SQL #N     │
│            │  │            │  │            │
│ ┌────────┐ │  │ ┌────────┐ │  │ ┌────────┐ │
│ │SQL 审计│ │  │ │SQL 审计│ │  │ │SQL 审计│ │  ← [RC-04/05] 安全层
│ └────────┘ │  │ └────────┘ │  │ └────────┘ │
│ DuckDB     │  │ DuckDB     │  │ DuckDB     │
│ (memory)   │  │ (memory)   │  │ (memory)   │
│ /healthz   │  │ /healthz   │  │ /healthz   │  ← [RH-07] HTTP 探针
│ /ready     │  │ /ready     │  │ /ready     │  ← [RC-06] catalog 就绪检查
└────┬───────┘  └────┬───────┘  └────┬───────┘
     │              │              │
     │  ┌───── DDL 自同步 ─────────┐  │
     │  │ 执行 DDL 的实例：         │  │
     │  │   CAS 写入 catalog.json  │  │
     │  │   → 成功后 reconcile 本地 │  │
     │  │ 其他实例：                │  │
     │  │   HEAD ETag → 变化时 GET │  │
     │  │   → reconcile（含 DROP）  │  │
     │  └──────────────────────────┘  │
     │              │              │
     └──────────────┼──────────────┘
                    ↓
  ┌──────────────────────────────────┐
  │          MinIO Cluster            │
  │   s3://warehouse/                 │
  │   ├── orders/**/*.parquet         │  ← 业务数据（DI 写入）
  │   ├── customers/*.parquet         │
  │   ├── lineitem/**/*.parquet       │
  │   └── _catalog/                   │  ← Catalog（Flight SQL 自管理）
  │       ├── catalog.json            │     唯一真相源（ETag 变更检测）
  │       └── history/                │     历史版本（可选）
  └──────────────────────────────────┘

  ┌────────────────────────────────────────────────┐
  │  Monitoring Stack                               │
  │  Prometheus → Grafana → AlertManager            │
  └────────────────────────────────────────────────┘
```

**DDL 流转路径**：DI → LB → Flight SQL 某实例（CAS 写 catalog.json → reconcile 本地）→ 其他实例（ETag 轮询 → reconcile）

**查询流转路径**：Client → LB → Flight SQL 任意实例 → DuckDB VIEW → MinIO Parquet

### 3.2 关键设计决策

| 决策 | 选择 | 理由 |
|------|------|------|
| DuckDB 运行模式 | 纯内存（`:memory:`），需修复 `fs::absolute` 问题（RC-01） | 无需本地文件，实例无状态 |
| 数据访问方式 | `read_parquet('s3://...')` 的 VIEW | 解耦存储与计算 |
| 实例间状态 | 仅 catalog 共享（MinIO），单对象原子写入（RC-02） | 数据无状态，catalog 通过 MinIO 自同步 |
| VIEW 定义来源 | Flight SQL 自管理，Catalog-first CAS（RC-03） | DDL 先 CAS 写入 MinIO，成功后 reconcile 到本地 |
| 写入路径 | DI → MinIO（Parquet）+ DI → Flight SQL（DDL） | 数据和元数据分离 |
| 读保护方式 | SQL 审计层（非 DuckDB READONLY 模式，RH-04） | READONLY 与 catalog DDL 互斥 |
| 扩缩策略 | K8s HPA（CPU + memory + 自定义 metrics，RH-06） | 无状态，秒级扩缩 |
| 安全边界 | SQL 审计层 + 两级角色（query/admin） | 防止越权访问和凭证泄露（RC-04/05, RH-10） |

---

## 四、核心问题与方案设计

### 4.1 VIEW Catalog 同步——DDL 自管理方案

#### 4.1.1 问题本质

多实例架构下，DI 通过 JDBC 发送的 `CREATE VIEW` 经 LB 打到**某一个**实例，其他实例不知道这个变更。

关键洞察：Flight SQL 是 DDL 的直接接收者。问题不是"如何从外部同步 catalog"，而是"Flight SQL 集群自身如何传播 DDL"。

```
传统思路（被动）：  外部 catalog 源 → 推送/拉取 → Flight SQL 实例
本方案（主动）：    Flight SQL 接收 DDL → 自行持久化 → 集群自同步
```

#### 4.1.2 方案演进对比

在确定最终方案之前，以下是评估过的各种方案：

| 方案 | 描述 | DI 改动 | 新增依赖 | Catalog 归属 |
|------|------|---------|---------|-------------|
| A. 外部 INIT_SQL | VIEW DDL 硬编码在启动配置中 | 需同步维护 | 无 | 外部 |
| B. 外部 Catalog API | 新建 HTTP 服务读 MySQL | 零 | HTTP API 服务 | 外部（MySQL） |
| C. MQ 广播 | DI 发 VIEW 变更事件到 Kafka/Redis | 中 | MQ | 外部 |
| D. DI 推送到每个实例 | DI 调用所有 Flight SQL 实例的 DDL | 大 | 无 | 外部 |
| **E. DDL 自管理（推荐）** | **Flight SQL 拦截 DDL，自动持久化到 MinIO，集群自同步** | **零** | **无（MinIO 已有）** | **Flight SQL 自身** |

**选择方案 E 的理由**：
- DI 无需任何改动——它还是 JDBC 发 CREATE VIEW，和今天完全一样
- 不引入新的服务或依赖（MinIO 已在架构中）
- Catalog 所有权属于 Flight SQL 集群自身，架构自洽
- 冷启动和热同步使用同一机制，简洁统一

#### 4.1.3 方案 E 详细设计：Catalog-first CAS + 全量快照同步

> **v2.1 修订**：原设计"先本地执行 DDL → 再持久化 → 失败回滚"存在三个根本缺陷：(1) DROP/REPLACE 的回滚需要 pre-image，不可靠；(2) 双对象写入（views.sql + version）本质非原子；(3) `CREATE OR REPLACE VIEW` 不能传播 DROP VIEW 语义。
>
> 修订为 **Catalog-first** 模式：MinIO 上的 `catalog.json` 是唯一真相源（source of truth），DDL 先 CAS 更新 catalog，再按新快照应用到本地。

**核心原则**：
- **单对象**：catalog 是一个 JSON 文件（`catalog.json`），不再有独立的 `version` 文件
- **变更检测**：通过 S3 `ETag` / `Last-Modified` HEAD 请求检测变更（零额外对象）
- **CAS 写入**：DDL 通过 `If-Match: <ETag>` 条件写入实现原子更新
- **全量快照同步**：同步方按快照做 reconcile（CREATE 新增 + DROP 删除 + REPLACE 变更）

**整体流程**：

```
DI ──JDBC CREATE VIEW──→ [Flight SQL #1]（LB 选中）
                               │
                               ├── 1. 读取 MinIO catalog.json + ETag
                               ├── 2. 在内存中修改 catalog（添加/删除/替换 VIEW 定义）
                               ├── 3. CAS 写入 MinIO：PutObject If-Match: <旧ETag>
                               │      ├── 成功 → 4. 按新快照应用到本地 DuckDB
                               │      └── 412 冲突 → 重新读取 → merge → 指数退避重试（可配置，默认最多 5 次）
                               └── 5. 返回客户端成功 ✓

            [Flight SQL #2]  [Flight SQL #3]  ...  [Flight SQL #N]
                   │              │                     │
                   └──── 后台线程每 5-10s HEAD catalog.json ───┘
                         ETag 变了 → GET catalog.json → reconcile 应用
                         ETag 没变 → 跳过（HEAD 请求，极轻量）
```

**DDL 拦截点**（`DoPutCommandStatementUpdate` 中）：

```cpp
// 伪代码
arrow::Result<int64_t> DoPutCommandStatementUpdate(
        const ServerCallContext& context, const StatementUpdate& update, ...) {
    auto sql = update.query;

    // VIEW DDL 禁止在事务内执行（事务绑定到单实例，与集群 catalog 语义冲突）
    if (IsViewDDL(sql)) {
        if (!update.transaction_id.empty()) {
            return Status::Invalid(
                "VIEW DDL 不允许在事务内执行，请使用 auto-commit 模式");
        }

        // 前置条件：sync_connection_ 已初始化（由 CatalogSyncThread 完成）
        // ReadinessProbe 在 initial_sync_done_ 前返回 not-ready，K8s 不分配流量
        // 此处显式检查，防御绕过 readinessProbe 的直连场景
        if (!initial_sync_done_.load()) {
            return Status::Unavailable("服务尚未就绪，catalog 同步未完成");
        }

        // Catalog-first：预验证 → CAS 提交 → reconcile 本地
        // [L1] 可配置重试 + 指数退避（借鉴 DuckLake 的 max_retry_count / retry_wait_ms / retry_backoff）
        const int max_retry = config.catalog_max_retry;           // 默认 5，env: CATALOG_MAX_RETRY
        const int base_wait_ms = config.catalog_retry_wait_ms;    // 默认 100ms，env: CATALOG_RETRY_WAIT_MS
        const double backoff = config.catalog_retry_backoff;      // 默认 2.0，env: CATALOG_RETRY_BACKOFF
        for (int retry = 0; retry < max_retry; ++retry) {
            if (retry > 0) {
                // 指数退避：100ms → 200ms → 400ms → 800ms → ...（上限 5000ms）
                int wait_ms = std::min(
                    static_cast<int>(base_wait_ms * std::pow(backoff, retry - 1)),
                    5000);  // 防止 pow 溢出导致异常等待
                std::this_thread::sleep_for(std::chrono::milliseconds(wait_ms));
            }
            // 1. 读取当前 catalog + ETag（404 时 bootstrap 空 catalog）
            //    统一签名：Result<CatalogWithETag> ReadCatalogFromMinIO()
            ARROW_ASSIGN_OR_RAISE(auto catalog_with_etag, ReadCatalogFromMinIO());
            auto& [catalog, etag] = catalog_with_etag;
            //    如果 404：用 If-None-Match:* 创建空 catalog，
            //    成功后 etag = 新 ETag；412 则 GET 已有 catalog

            // 2. 在内存中构建新 catalog（不碰本地 DuckDB）
            auto new_catalog = catalog.ApplyDDL(sql);

            // 3. 预验证：在事务中试执行核心 DDL，然后 ROLLBACK（不改动本地）
            //    独立作用域：guard 在 '}' 处析构，确保 ROLLBACK 在进入步骤 4 前完成
            {
                auto validate_conn = CreateDedicatedConnection();
                validate_conn.Execute("BEGIN TRANSACTION");
                auto rollback_guard = MakeScopeGuard([&] noexcept {
                    try { validate_conn.Execute("ROLLBACK"); } catch (...) {}
                });
                try {
                    auto validate_result = ReconcileCore(validate_conn, new_catalog);
                    if (!validate_result.ok()) {
                        return Status::Invalid("DDL 预验证失败: ",
                                               validate_result.message());
                    }
                } catch (const std::exception& e) {
                    // ReconcileCore 内部 Execute 抛异常 → 转为业务错误返回
                    // rollback_guard 析构时自动 ROLLBACK
                    return Status::Invalid("DDL 预验证异常: ", e.what());
                }
            }  // ← validate_conn + rollback_guard 析构，事务已回滚

            // 4. 预验证通过 → CAS 写回 MinIO
            // [L2] Best-effort 归档旧版本（借鉴 Iceberg 不可变历史）
            // 在 CAS 写入前保存旧 catalog 内容到 history/ 目录
            // 写入前归档，确保 history/catalog_v{N}.json 保存的是版本 N 的真实内容
            try {
                PutObject(catalog_s3_path_ + "/history/catalog_v"
                          + std::to_string(catalog.version) + ".json",
                          SerializeCatalog(catalog));
            } catch (...) {
                ARROW_LOG(WARNING) << "Catalog archive failed for v" << catalog.version;
            }

            auto cas_result = WriteCatalogToMinIO(new_catalog, etag);
            if (cas_result.ok()) {

                // 5. 已提交 → reconcile 本地（持锁串行化）
                //    前置条件：sync_connection_ 已初始化（函数入口处 initial_sync_done_ 检查保障）
                std::lock_guard<std::mutex> lock(catalog_mutex_);
                auto apply_result = ReconcileLocal(sync_connection_, new_catalog);
                if (apply_result.ok()) {
                    local_catalog_ = new_catalog;  // 同步更新内存中的 catalog 快照
                } else {
                    // 提交后本地应用失败：不回滚全局 catalog
                    // 标记本实例 not-ready，等待同步线程下次 reconcile 修复
                    ARROW_LOG(ERROR) << "Catalog 已提交但本地应用失败: "
                                     << apply_result.message()
                                     << " — 实例将置为 not-ready";
                    mark_not_ready_ = true;
                }
                return 1;  // 向客户端返回成功（catalog 已持久化）
            }
            if (cas_result.Is412Conflict()) {
                continue;  // ETag 冲突，重试
            }
            return cas_result.status();  // 其他 MinIO 错误
        }
        return Status::IOError("Catalog CAS 写入重试次数耗尽（max_retry=" +
                               std::to_string(max_retry) + "）");
    }

    // 非 VIEW DDL/DML 正常执行
    ARROW_ASSIGN_OR_RAISE(auto lc, GetConnection(update.transaction_id))
    ARROW_ASSIGN_OR_RAISE(auto stmt, DuckDBStatement::Create(lc.connection, sql))
    return stmt->ExecuteUpdate();
}
```

> **三阶段安全保证**：
> 1. **预验证**（步骤 3）：在独立连接上 `BEGIN TRANSACTION` → `ReconcileCore()`（无事务版本）→ `ROLLBACK`。由外层管理事务边界，避免与 `ReconcileLocal` 内部事务嵌套。ROLLBACK 后本地无残留。预验证失败 → 不提交，直接返回错误。
> 2. **CAS 提交**（步骤 4）：预验证通过才写入 MinIO。CAS 确保并发安全。
> 3. **降级语义**（步骤 5）：如果提交后本地 reconcile 意外失败（极低概率——预验证已通过），不回滚全局 catalog（它是正确的），而是将本实例标记为 `mark_not_ready_`，`IsReady()` 返回 false，K8s readinessProbe 将该实例从 Service Endpoints 摘除。同步线程下一轮会重新 reconcile，成功后清除 `mark_not_ready_`。其他实例不受影响。
>
> **DDL 与事务**：VIEW DDL 操作的是集群级 catalog（MinIO），不属于单实例 DuckDB 事务范畴。`transaction_id != ""` 时直接拒绝 VIEW DDL，避免语义混乱。
>
> **Read-after-write 一致性说明**：
> - **正常路径**（步骤 5 reconcile 成功，绝大多数情况）：DDL 发起实例立即可见新 VIEW，同连接 read-after-write 有保证。
> - **降级路径**（极低概率：CAS 成功但本地 reconcile 失败）：`mark_not_ready_` 被设置，readinessProbe 失败后 K8s 将该实例从 Service Endpoints 摘除。**注意**：readiness 仅影响新连接路由，已有 TCP 连接上的后续请求仍会打到该实例。因此降级路径下同连接的 read-after-write **不保证**——DDL 返回成功但同连接后续 SELECT 可能看不到新 VIEW。DI 的 JDBC 长连接可能命中此窗口。
> - **缓解措施**：(1) 预验证（步骤 3）已通过 BEGIN/ROLLBACK 确认 SQL 合法，步骤 5 失败的概率极低（仅可能是并发 reconcile 冲突等极端场景）；(2) 同步线程下一轮会修复并清除 `mark_not_ready_`；(3) 若需强保证，可在 DDL 返回成功后额外做一次 `SELECT * FROM <new_view> LIMIT 0` 验证。
> - **跨实例**：最终一致（5-10s 同步间隔）。
> - **对 Q8 的回答**：正常路径满足"DDL 后立即可查"。极端降级场景下存在短暂窗口，但概率极低且可自恢复。

**Catalog 格式**（`catalog.json`，单对象）：

```json
{
  "version": 47,
  "generated": "2026-02-14T10:30:00Z",
  "source_instance": "flight-sql-7b8f9-xk2pz",
  "views": {
    "orders": {
      "sql": "SELECT * FROM read_parquet('s3://warehouse/orders/**/*.parquet', hive_partitioning=true)",
      "created": "2026-02-10T08:00:00Z",
      "updated": "2026-02-14T10:30:00Z"
    },
    "customers": {
      "sql": "SELECT * FROM read_parquet('s3://warehouse/customers/*.parquet')",
      "created": "2026-02-10T08:00:00Z",
      "updated": "2026-02-10T08:00:00Z"
    }
  }
}
```

> **为什么 JSON 而非 SQL 文件**：
> - JSON 是结构化数据，方便做 diff / merge / 校验
> - VIEW 列表可直接遍历（检测删除），不依赖 SQL 解析
> - 版本号、时间戳、来源实例等元数据自然嵌入
> - 可扩展（未来加 schema version、权限信息等）

**Reconcile 算法**（本地 DuckDB 按快照对齐）：

```cpp
// 标识符安全引用：双引号包裹 + 内部双引号转义（SQL 标准）
std::string QuoteIdentifier(const std::string& name) {
    std::string escaped = name;
    // 将 name 中的 " 替换为 ""（SQL 标准转义）
    size_t pos = 0;
    while ((pos = escaped.find('"', pos)) != std::string::npos) {
        escaped.insert(pos, 1, '"');
        pos += 2;
    }
    return "\"" + escaped + "\"";
}

// 核心 reconcile 逻辑（无事务管理，由调用方控制事务边界）
// 预验证和正式 reconcile 共用此函数，避免逻辑分叉
Status ReconcileCore(Connection& conn, const Catalog& catalog) {
    // 1. 获取本地受管 VIEW（仅 catalog 管理的 schema，默认 'main'）
    //    排除系统 VIEW、临时 VIEW 和非受管 schema 中的 VIEW
    //    QueryManagedViews 使用 schema 过滤：
    //      SELECT view_name FROM duckdb_views()
    //      WHERE schema_name = 'main' AND NOT internal
    auto local_views = QueryManagedViews(conn);

    // 2. 删除 catalog 中不存在的受管 VIEW（传播 DROP VIEW 语义）
    //    先删后建：避免依赖链冲突（旧 VIEW 可能依赖即将被替换的定义）
    //    使用 CASCADE 确保依赖此 VIEW 的其他受管 VIEW 同步清理
    for (auto& [name, _] : local_views) {
        if (catalog.views.find(name) == catalog.views.end()) {
            conn.Execute("DROP VIEW IF EXISTS " + QuoteIdentifier(name) + " CASCADE");
        }
    }

    // 3. 按依赖拓扑排序后 CREATE OR REPLACE 所有 VIEW
    //    VIEW A 依赖 VIEW B → B 先创建。catalog.views 须按拓扑序存储，
    //    或此处调用 TopologicalSort(catalog.views) 排序。
    //    若存在循环依赖（理论上 VIEW 不应有），返回错误。
    //    VIEW 名使用 QuoteIdentifier 安全引用（防止关键字冲突 / SQL 注入）
    auto sorted_views = TopologicalSort(catalog.views);  // 依赖在前，被依赖在后
    if (!sorted_views.ok()) {
        return sorted_views.status();  // 循环依赖 → 报错
    }
    for (auto& [name, def] : *sorted_views) {
        conn.Execute("CREATE OR REPLACE VIEW " + QuoteIdentifier(name)
                     + " AS " + def.sql);
    }

    return Status::OK();
}

// 事务化 reconcile：包裹 BEGIN/COMMIT，失败 ROLLBACK（DDL 步骤 5 和同步线程使用）
// 注意：不得在事务块内使用 ARROW_RETURN_NOT_OK 等早返回宏，否则会绕过 ROLLBACK。
Status ReconcileLocal(Connection& conn, const Catalog& catalog) {
    try {
        conn.Execute("BEGIN TRANSACTION");
        auto status = ReconcileCore(conn, catalog);
        if (!status.ok()) {
            conn.Execute("ROLLBACK");
            return status;
        }
        conn.Execute("COMMIT");
        return Status::OK();
    } catch (const std::exception& e) {
        // BEGIN 可能已成功，best-effort ROLLBACK（若 BEGIN 本身失败则 ROLLBACK 也无害）
        try { conn.Execute("ROLLBACK"); } catch (...) {}
        return Status::IOError("ReconcileLocal failed: ", e.what());
    }
}
```

> **标识符安全**（v2.3 新增）：VIEW 名来自用户 DDL，可能包含 SQL 关键字（如 `order`）、双引号或特殊字符。`QuoteIdentifier()` 用 SQL 标准双引号包裹标识符并转义内部引号，防止 SQL 拼接注入和语法错误。此函数也应用于 DDL 拦截时的 `catalog.ApplyDDL(sql)` 内部——将用户 DDL 中的 VIEW 名标准化后存入 catalog.json。

> **DROP VIEW 传播**（v2.1 新增）：原设计仅用 `CREATE OR REPLACE`，无法传播 DROP VIEW。新的 reconcile 算法显式对比本地 VIEW 集合与 catalog 快照，删除 catalog 中不存在的 VIEW。这确保了：
> - DROP VIEW 在执行实例 → CAS 更新 catalog（删除条目）→ 其他实例 reconcile 时检测到 VIEW 消失 → DROP
> - 权限回收生效：被 DROP 的 VIEW 在所有实例上不可查询

**其他实例同步线程**：

> 使用**独立的 DuckDB Connection**（RC-07），通过 ETag 做变更检测，reconcile 包含完整的 CREATE/DROP/REPLACE 语义。

```cpp
void CatalogSyncThread() {
    // sync_connection_ 是类成员，DDL 路径和同步线程共享同一连接（通过 catalog_mutex_ 串行化）
    sync_connection_ = CreateDedicatedConnection();
    catalog_sync_alive_ = true;
    std::string last_etag = "";
    int consecutive_failures = 0;
    constexpr int kMaxConsecutiveFailures = 3;  // 连续失败 3 次后标记 not-ready

    while (running_.load()) {
        try {
            // HEAD 请求检测 ETag 变化（极轻量，无 body 传输）
            // catalog_s3_path_ 由 CATALOG_S3_PATH 环境变量初始化（默认 "s3://warehouse/_catalog"）
            auto head_result = HeadS3Object(catalog_s3_path_ + "/catalog.json");

            if (head_result.IsNotFound()) {
                // 404 分支：区分首次部署（bootstrap）和运行中误删（fail-closed）
                if (initial_sync_done_.load()) {
                    // 运行中 catalog.json 消失 → fail-closed，不自动重建空 catalog
                    // 防止误删导致全局 VIEW 被清空（灾难性数据丢失）
                    ++consecutive_failures;
                    ARROW_LOG(ERROR) << "catalog.json 404 but initial_sync_done=true — "
                                     << "possible accidental deletion, refusing to bootstrap ("
                                     << consecutive_failures << "/" << kMaxConsecutiveFailures << ")";
                    if (consecutive_failures >= kMaxConsecutiveFailures) {
                        mark_not_ready_ = true;
                    }
                    sleep(sync_interval_);
                    continue;
                }
                // 首次部署：catalog.json 尚不存在 → bootstrap
                Catalog empty_catalog{0, {}};
                auto bootstrap = WriteCatalogToMinIO(empty_catalog, /*If-None-Match:*/ "*");
                if (bootstrap.ok()) {
                    // 本实例创建成功 → reconcile 到空 catalog
                    std::lock_guard<std::mutex> lock(catalog_mutex_);
                    auto rc = ReconcileLocal(sync_connection_, empty_catalog);
                    if (rc.ok()) {
                        last_etag = bootstrap.etag();
                        local_catalog_ = empty_catalog;
                        mark_not_ready_ = false;
                        last_sync_epoch_ms_ = now_ms();
                        initial_sync_done_ = true;
                        consecutive_failures = 0;
                    } else {
                        ++consecutive_failures;
                        ARROW_LOG(ERROR) << "Bootstrap reconcile failed ("
                                         << consecutive_failures << "/" << kMaxConsecutiveFailures << ")";
                        if (consecutive_failures >= kMaxConsecutiveFailures) {
                            mark_not_ready_ = true;
                        }
                    }
                } else if (bootstrap.Is412Conflict()) {
                    // 其他实例已创建 → 必须 GET + reconcile 才能就绪
                    auto read_result = ReadCatalogFromMinIO();
                    if (!read_result.ok()) {
                        ++consecutive_failures;
                        ARROW_LOG(ERROR) << "Bootstrap 412 GET failed: " << read_result.status().message();
                        if (consecutive_failures >= kMaxConsecutiveFailures) mark_not_ready_ = true;
                        sleep(sync_interval_);
                        continue;
                    }
                    auto& [catalog, fetched_etag] = *read_result;
                    std::lock_guard<std::mutex> lock(catalog_mutex_);
                    auto rc = ReconcileLocal(sync_connection_, catalog);
                    if (rc.ok()) {
                        local_catalog_ = catalog;
                        mark_not_ready_ = false;  // 恢复就绪（与普通同步一致）
                        last_etag = fetched_etag;
                        last_sync_epoch_ms_ = now_ms();
                        initial_sync_done_ = true;
                        consecutive_failures = 0;
                    } else {
                        ++consecutive_failures;
                        ARROW_LOG(ERROR) << "Bootstrap 412 reconcile failed ("
                                         << consecutive_failures << "/" << kMaxConsecutiveFailures << ")";
                        if (consecutive_failures >= kMaxConsecutiveFailures) {
                            mark_not_ready_ = true;
                        }
                    }
                } else {
                    // 其他错误（网络等）→ 计入失败，保持 not-ready
                    ++consecutive_failures;
                    ARROW_LOG(ERROR) << "Bootstrap other error ("
                                     << consecutive_failures << "/" << kMaxConsecutiveFailures << ")";
                    if (consecutive_failures >= kMaxConsecutiveFailures) {
                        mark_not_ready_ = true;
                    }
                }
                sleep(sync_interval_);  // 避免 bootstrap 失败时热循环
                continue;
            }
            // HEAD 非 404 但也可能是其他错误（网络超时、权限拒绝等）
            if (!head_result.ok()) {
                ++consecutive_failures;
                ARROW_LOG(ERROR) << "HEAD catalog.json failed: " << head_result.status().message()
                                 << " (" << consecutive_failures << "/" << kMaxConsecutiveFailures << ")";
                if (consecutive_failures >= kMaxConsecutiveFailures) mark_not_ready_ = true;
                sleep(sync_interval_);
                continue;
            }
            auto [new_etag, _] = *head_result;  // 正常 200（此处已确认 ok()）

            if (new_etag != last_etag) {
                // ReadCatalogFromMinIO() 统一返回 Result<CatalogWithETag>
                auto read_result = ReadCatalogFromMinIO();
                if (!read_result.ok()) {
                    ++consecutive_failures;
                    ARROW_LOG(ERROR) << "Catalog GET failed: " << read_result.status().message();
                    if (consecutive_failures >= kMaxConsecutiveFailures) mark_not_ready_ = true;
                    sleep(sync_interval_);  // 防止热循环
                    continue;  // 不更新 last_etag → 下轮重试
                }
                auto& [catalog, fetched_etag] = *read_result;
                Status rc;
                {
                    std::lock_guard<std::mutex> lock(catalog_mutex_);
                    rc = ReconcileLocal(sync_connection_, catalog);
                    if (rc.ok()) {
                        local_catalog_ = catalog;
                        mark_not_ready_ = false;  // reconcile 成功，恢复就绪
                        consecutive_failures = 0;
                    }
                }
                if (rc.ok()) {
                    last_etag = fetched_etag;  // 用实际 GET 的 ETag，避免 HEAD/GET 间并发更新引入多余 reconcile
                    last_sync_epoch_ms_ = now_ms();  // 仅成功时刷新心跳
                    initial_sync_done_ = true;
                    ARROW_LOG(INFO) << "Catalog synced to version " << catalog.version;
                } else {
                    ++consecutive_failures;
                    ARROW_LOG(ERROR) << "Catalog reconcile failed ("
                                     << consecutive_failures << "/"
                                     << kMaxConsecutiveFailures << "): "
                                     << rc.message();
                    if (consecutive_failures >= kMaxConsecutiveFailures) {
                        mark_not_ready_ = true;  // 持续失败，主动降级
                        ARROW_LOG(ERROR) << "连续同步失败达阈值，实例置为 not-ready";
                    }
                    // 不更新 last_etag → 下轮重试；不刷新 last_sync_epoch_ms_ → 心跳超时兜底
                }
            } else {
                last_sync_epoch_ms_ = now_ms();  // ETag 未变（无需 reconcile），刷新心跳
                consecutive_failures = 0;        // 系统正常，清零连续失败计数
                mark_not_ready_ = false;         // 恢复就绪（HEAD 成功 = MinIO 可达 + catalog 存在）
            }
        } catch (const std::exception& e) {
            ++consecutive_failures;
            ARROW_LOG(ERROR) << "Catalog sync error (" << consecutive_failures
                             << "/" << kMaxConsecutiveFailures << "): " << e.what();
            if (consecutive_failures >= kMaxConsecutiveFailures) {
                mark_not_ready_ = true;
            }
            // 不刷新 last_sync_epoch_ms_ → 心跳超时兜底
        }
        sleep(sync_interval_);
    }
    catalog_sync_alive_ = false;
}
```

**就绪检查逻辑**：

> **v2.1+ 修正**：`IsReady()` 由 4 条件组成（见下方代码）。空 catalog 首次部署时，同步线程读取到空 catalog.json 后设置 `initial_sync_done_ = true`，结合其他 3 条件共同决定就绪状态。
>
> **并发安全**：`IsReady()` 在 HTTP 健康检查线程调用，而这 4 个字段在同步线程和 DDL 路径写入。为避免数据竞争，布尔字段声明为 `std::atomic<bool>`，时间戳字段使用 `std::atomic<int64_t>`（存储 epoch ms）。注意：`std::atomic` 是否 lock-free 取决于平台和类型，实现时应通过 `static_assert(atomic<T>::is_always_lock_free)` 验证，或改用 `std::mutex` 保护。`catalog_mutex_` 仅保护 `local_catalog_` 和 `ReconcileLocal` 操作。

```cpp
// 字段声明（类成员）
std::atomic<bool> running_{true};              // 同步线程读、生命周期管理写（原子保护）
std::atomic<bool> catalog_sync_alive_{false};
std::atomic<bool> initial_sync_done_{false};
std::atomic<bool> mark_not_ready_{false};
std::atomic<int64_t> last_sync_epoch_ms_{0};  // epoch ms（实现时 static_assert is_always_lock_free）
std::string catalog_s3_path_;                  // 由 CATALOG_S3_PATH 环境变量初始化
int64_t sync_interval_ms_;                     // CATALOG_SYNC_INTERVAL_SEC * 1000（默认 10000ms）
static constexpr int kHeartbeatMultiplier = 6; // 心跳阈值 = sync_interval_ms_ * 6

bool IsReady() {
    return catalog_sync_alive_.load()                          // 同步线程存活
        && initial_sync_done_.load()                           // 首次同步已完成（含空 catalog 场景）
        && !mark_not_ready_.load()                             // 未因 DDL 本地应用失败而降级
        && (now_ms() - last_sync_epoch_ms_.load())
            < sync_interval_ms_ * kHeartbeatMultiplier;     // 默认 sync_interval * 6（如 10s*6=60s）
                                                             // 与 CATALOG_SYNC_INTERVAL_SEC 联动
}
```

> **降级与恢复**（v2.3 修正）：`mark_not_ready_` 在 DDL 提交后本地 reconcile 失败时被设为 `true`，`IsReady()` 返回 `false`，K8s 摘除该实例。同步线程下一轮 reconcile 成功后在锁内清除 `mark_not_ready_ = false`，恢复就绪状态。
>
> **Reconcile 串行化**（v2.4 新增）：DDL 提交路径（步骤 5）和同步线程都会调用 `ReconcileLocal`，必须通过 `catalog_mutex_` 互斥锁串行化。原因：
> - DuckDB 元数据 DDL（CREATE/DROP VIEW）在同一实例上并发执行可能互相干扰
> - 并发 reconcile 可能导致本地 VIEW 集合在中间状态被另一方读取，触发误判
> - 锁粒度：仅包裹 reconcile 操作本身（毫秒级），不影响查询吞吐
> - 预验证（步骤 3）在独立连接上用事务包裹执行，**不需要持锁**（与 reconcile 连接隔离）

**新实例冷启动**：同步线程首次运行时 `last_etag=""` 必然触发全量同步。如果 MinIO 上尚无 catalog.json（全新部署），则创建空 catalog 并标记 `initial_sync_done_=true`。无需 initContainer。

**Bootstrap 协议**（全新部署、catalog.json 尚不存在时）：

> **运行中 404 与首次部署 404 的区分**（v2.17 新增）：同步线程通过 `initial_sync_done_` 区分两种场景。若 `initial_sync_done_=true` 时收到 404，说明 catalog 被意外删除——此时 **fail-closed**（拒绝自动重建空 catalog，避免全局 VIEW 被清空），计入连续失败并告警。仅 `initial_sync_done_=false` 时执行 bootstrap。

```
场景 A：同步线程发现 404 且 initial_sync_done_=false（首次部署）
  → 创建空 catalog（`{"version":0, "views":{}}`）
  → CAS 写入 MinIO，使用 If-None-Match: *（仅当对象不存在时写入）
    ├── 成功（201）→ reconcile 到空 catalog → 就绪
    └── 412 冲突（其他实例已创建）→ GET 读取已有 catalog → reconcile → 就绪

场景 A'：同步线程发现 404 且 initial_sync_done_=true（运行中误删）
  → fail-closed：不重建空 catalog，计入连续失败 + ARROW_LOG(ERROR)
  → 连续失败达阈值 → mark_not_ready_，K8s 摘流 + 运维告警
  → 运维恢复 catalog.json 后，同步线程自动恢复

场景 B：DDL 请求到达但 catalog.json 不存在
  → DDL 入口处检查 initial_sync_done_：
    ├── false → 返回 Unavailable（服务尚未就绪），等待同步线程完成 bootstrap
    └── true → ReadCatalogFromMinIO() 返回 404 → 返回错误"catalog.json 不存在，请联系运维"
  → DDL 不参与 bootstrap，由同步线程统一处理
```

> **为什么需要 `If-None-Match: *`**：多个 Pod 同时冷启动时，都可能检测到 catalog 不存在并尝试初始化。`If-None-Match: *` 保证只有第一个写入成功，其余 Pod 收到 412 后读取已有的 catalog。避免后写者覆盖先写者（包括先写者可能已经接收了 DDL 并写入了 VIEW 定义）。

#### 4.1.4 并发 DDL 安全性

两个 DI 请求同时发 CREATE VIEW 到不同实例的场景：

```
T=0  DI 请求 A → Instance #1: CREATE VIEW foo ...
T=0  DI 请求 B → Instance #2: CREATE VIEW bar ...

#1 读 catalog ETag=E0 → 内存加 foo → CAS If-Match:E0 → 成功（ETag→E1）
#2 读 catalog ETag=E0 → 内存加 bar → CAS If-Match:E0 → 412 冲突！
#2 重新读 catalog ETag=E1 → 内存包含 {foo} → 加 bar → CAS If-Match:E1 → 成功（ETag→E2）
```

**解决方案：CAS（Compare-And-Swap）**

CAS 已内置于 DDL 流程（4.1.3 节），不需要额外的锁或协调服务：

```
1. GET catalog.json + 记录 ETag
2. 在内存中修改 catalog（添加/删除/替换 VIEW）
3. PUT catalog.json If-Match: <原 ETag>
   - 200 OK → 按新快照 reconcile 本地 DuckDB → 返回成功
   - 412 Precondition Failed → 冲突：
     a. 重新 GET catalog.json（获取新 ETag）
     b. 在新快照上重新应用本次 DDL
     c. 指数退避重试 PUT（可配置，默认最多 5 次，上限 5000ms）
```

> **MinIO ETag 支持**：MinIO 完整实现 S3 `PutObject` 的 `If-Match` / `If-None-Match` 条件头，可实现 CAS 语义。
>
> **标准 S3 兼容性**：AWS S3 不支持 `PutObject If-Match`。如需迁移到标准 S3，可选：(a) 使用 S3 Object Lock / VersionId 模拟 CAS；(b) 使用 DynamoDB 做分布式锁；(c) 使用 leader election（见 4.1.6 备选方案）。

实际上 DDL 频率很低（一天几次到几十次），冲突概率接近于零。

#### 4.1.5 Catalog MinIO 存储结构

> **v2.1 修订**：移除独立 `version` 文件。变更检测统一使用 S3 ETag（HEAD 请求），彻底消除双对象一致性问题。

```
s3://warehouse/_catalog/
├── catalog.json           # 唯一真相源：全量 VIEW 定义（JSON），含版本号
│                          # 变更检测：HEAD 请求读 ETag（无 body 传输）
│                          # 并发控制：PutObject If-Match:<ETag>
├── init_settings.sql      # DuckDB 全局设置（memory_limit, threads 等）
└── history/               # 历史版本（DDL 写入前 best-effort 归档，用于回滚和审计）
    ├── catalog_v45.json   # 版本 45 的完整 catalog 内容（CAS 写入版本 46 前归档）
    ├── catalog_v46.json
    └── catalog_v47.json
```

> **变更检测开销**：HEAD 请求不传输 body，仅返回 ETag + Content-Length 等 header。对 MinIO 的负载几乎为零，且比读取独立 version 文件更可靠（ETag 是 S3 协议原生保证的原子性标识）。

#### 4.1.6 备选方案：单写控制面（Leader Election）

> 如果 MinIO 版本不支持 `If-Match` 条件写入，或未来需要更强的一致性保证，可采用"单写控制面"模式：

```
┌──────────────┐
│ 控制面 Pod    │  ← Leader（唯一可写 catalog 的实例）
│ Flight SQL   │  ← 处理 DDL（DI 的 CREATE/DROP VIEW）
│ + DDL 权限   │  ← 写 catalog.json → MinIO
└──────┬───────┘
       │ catalog.json（MinIO）
       ↓
┌──────────────┐  ┌──────────────┐  ┌──────────────┐
│ 查询面 Pod #1│  │ 查询面 Pod #2│  │ 查询面 Pod #N│
│ Flight SQL   │  │ Flight SQL   │  │ Flight SQL   │  ← 只读同步 catalog
│ 只读（SQL审计）│ │ 只读         │  │ 只读         │  ← 不执行 DDL
└──────────────┘  └──────────────┘  └──────────────┘
```

**优势**：
- 不需要 CAS / If-Match，写入方只有一个，天然无冲突
- 控制面可独立扩缩（通常 1 副本即可，用 K8s Lease 做 leader election）
- 查询面完全只读，安全审计更简单

**劣势**：
- 控制面是单点（需 leader election 保障高可用）
- 需要将 DI 的 JDBC 连接指向控制面 Service（或通过 K8s 标签区分）
- 增加了部署复杂度

**当前选择**：v2.1 采用 CAS 方案（所有实例对等，DI 连接任意实例）。如果 Q9（MinIO 版本）确认不支持 `If-Match`，则降级到单写控制面方案。

#### 4.1.7 与 MySQL 备份的关系

DI 仍然将 VIEW 定义保存到 MySQL，这作为**独立备份**保留：
- MySQL 中的定义是 DI 的业务记录，供 DI 自身管理使用
- MinIO 上的 `catalog.json` 是 Flight SQL 集群的运行时 catalog
- 两者独立，互不依赖
- 灾难恢复时可从任一来源重建

---

### 4.2 MinIO 连接与凭证管理

#### 凭证注入方式

| 方式 | 安全性 | 适用场景 |
|------|--------|---------|
| 环境变量 + INIT_SQL | 中（进程列表可见） | 开发/测试 |
| K8s Secret → 环境变量 | 高 | 生产 K8s 部署 |
| IAM / STS 临时凭证 | 最高 | MinIO 支持 STS 时 |

推荐生产方式：
```yaml
# K8s Secret
apiVersion: v1
kind: Secret
metadata:
  name: minio-credentials
type: Opaque
data:
  access-key: <base64>
  secret-key: <base64>

# Pod 注入
env:
  - name: MINIO_ACCESS_KEY
    valueFrom:
      secretKeyRef:
        name: minio-credentials
        key: access-key
```

然后在 `INIT_SQL_COMMANDS` 中使用 **DuckDB Secret Manager**（RC-05：避免凭证通过 `duckdb_settings()` 泄露）：
```sql
-- 推荐：Secret Manager（凭证不可通过 duckdb_settings() 查询）
CREATE SECRET minio_secret (
    TYPE S3,
    KEY_ID '${MINIO_ACCESS_KEY}',
    SECRET '${MINIO_SECRET_KEY}',
    ENDPOINT 'minio.storage:9000',
    USE_SSL false,
    URL_STYLE 'path'
);
```

> **为什么不用 `SET s3_access_key_id`**：`SET` 注入的凭证可通过 `SELECT * FROM duckdb_settings()` 查看，任何已认证用户（含只读 query 角色）均可读取。Secret Manager 的凭证不暴露在 `duckdb_settings()` 中，配合 AST 白名单（禁止 `duckdb_secrets()`）实现双重保护。

> **注意**：当前 `flight_sql_library.cpp` 的 `INIT_SQL_COMMANDS` 处理需要增强，支持环境变量替换。

---

### 4.3 SQL 执行权限与安全加固

> 本节基于安全审核发现的 CRITICAL 和 HIGH 级问题新增。

#### 4.3.1 SQL 执行白名单（RC-04）

**问题**：当前任何认证用户可执行任意 SQL，包括：
- `SELECT * FROM read_parquet('s3://任意桶/任意路径/*.parquet')` — 越权读取
- `SELECT * FROM read_csv('s3://...')` — 读取非 Parquet 数据
- `COPY ... TO 's3://...'` — 写入数据到 S3
- `CALL system(...)` 等潜在危险函数

**解决方案：SQL 审计层**

在**所有接收或执行 SQL 的 Flight SQL 入口点**增加审计或票据防伪（共 5 个入口）：

| 入口方法 | 触发场景 | 审计策略 |
|---------|---------|---------|
| `GetFlightInfoStatement` | 客户端发送 ad-hoc SELECT | **AST 审计** query → 存入 `statement_cache_` → ticket 仅携带 handle |
| `DoGetStatement` | 客户端用票据取数据 | **handle 查找** + **角色校验兜底**：handle 无效或角色不匹配则拒绝 |
| `DoPutCommandStatementUpdate` | 客户端发送 ad-hoc DDL/DML | **AST 审计** query |
| `CreatePreparedStatement` | 客户端创建 Prepared Statement | **AST 审计** request.query |
| `DoPutPreparedStatementUpdate` | 客户端执行 PS 的 UPDATE 语句 | 已在 CreatePS 时审计 |

> **v2.6 定稿：`DoGetStatement` 票据防伪——服务端 handle 映射**
>
> 当前实现中 `GetFlightInfoStatement` 将 SQL 明文编码到 ticket（`EncodeTransactionQuery`，`duckdb_server.cpp:565`），`DoGetStatement` 从 ticket 解码后直接执行（`duckdb_server.cpp:715`）。恶意客户端可伪造 ticket 内容，绕过审计。
>
> **落地方案：服务端 handle 映射**（原方案 A，v2.6 确定为唯一实现方案）
>
> `GetFlightInfoStatement` 审计通过后，将 SQL 保存在服务端 `statement_cache_`（key 为随机 UUID handle），ticket 仅携带 handle。`DoGetStatement` 用 handle 查找 SQL 执行。handle 不可猜测，客户端无法注入任意 SQL。
>
> ```cpp
> // GetFlightInfoStatement 中（审计通过后）
> auto handle = GenerateUUID();
> {
>     std::lock_guard<std::mutex> lock(cache_mutex_);
>     // 绑定 sub（JWT 中的用户标识），而非仅绑定 role
>     statement_cache_[handle] = {sql, transaction_id, sub, role, now()};
> }
> auto ticket = Ticket{handle};  // ticket 不含 SQL 明文
>
> // DoGetStatement 中
> CacheEntry entry;
> {   // 锁仅包裹缓存查找+鉴权+消费，不覆盖后续 SQL 执行
>     std::lock_guard<std::mutex> lock(cache_mutex_);
>     auto it = statement_cache_.find(ticket.ticket);
>     if (it == statement_cache_.end())
>         return Status::KeyError("Invalid or expired ticket handle");
>     // TTL 到期判定（不依赖后台清理线程）
>     if (now() - it->second.created_at > kStatementCacheTTL) {
>         statement_cache_.erase(it);
>         return Status::KeyError("Ticket expired");
>     }
>     // 先鉴权再消费：防止错误身份用户"抢票作废"（DoS）
>     if (current_sub != it->second.sub || current_role != it->second.role)
>         return Status::Unauthorized("Identity mismatch");
>     entry = std::move(it->second);
>     statement_cache_.erase(it);  // 鉴权通过，一次性消费
> }  // 锁在此释放 —— 后续 SQL 执行不持锁
> // 执行 SQL（已在 GetFlightInfo 时审计过，此处无锁）
> ```
>
> **`statement_cache_` 生命周期治理**（Phase 1 必须同步实现）：
>
> | 策略 | 参数 | 说明 |
> |------|------|------|
> | **一次性消费** | — | `DoGetStatement` 取出后立即 `erase`，防止重放 |
> | **TTL 过期** | `kStatementCacheTTL = 300s`（5 分钟） | 超时未消费的条目由清理线程回收 |
> | **容量上限** | `kMaxStatementCache = 10000` | 超限时拒绝新 `GetFlightInfoStatement`（返回 503），防止内存无限增长 |
> | **后台清理** | 复用现有 `CleanupExpiredResources()` 循环 | 与 PS TTL、事务 TTL 共用清理线程，每 5s 扫描 |
>
> > **弃用方案 B（HMAC 签名）**：保留 SQL-in-ticket 模式并附加 HMAC 签名。缺点：(1) ticket 含 SQL 明文（可被客户端读取/分析）；(2) 无法实现一次性消费语义（无服务端状态则无法标记已用）；(3) 长 SQL 导致 ticket 体积膨胀。仅作为无法维护服务端状态时的降级选项。

```
用户 SQL 请求（ad-hoc 或 PreparedStatement 创建）
    ↓
┌─────────────────────────────────────────┐
│ SQL 审计层（新增，所有 SQL 入口统一调用） │
│                                          │
│ 0. 多语句检查（v2.4 新增）：              │
│    duckdb::Parser 解析后得到语句列表，    │
│    必须遍历并逐条审计每条语句。           │
│    若任一语句不合规则整体拒绝。           │
│    （不能只审计首条——多语句可藏恶意尾部） │
│                                          │
│ 1. 解析 SQL 类型（SELECT/DDL/DML/其他）   │
│ 2. 检查用户角色                           │
│    - query 角色：仅允许 SELECT            │
│    - admin 角色：允许 SELECT + VIEW DDL    │
│ 3. SELECT 语句检查：                      │
│    - 禁止直接调用 read_parquet/read_csv   │
│    - 禁止访问 duckdb_settings()           │
│    - 禁止访问 duckdb_secrets()            │
│    - 仅允许查询已注册的 VIEW              │
│ 4. 记录审计日志                           │
└─────────────────────────────────────────┘
    ↓ 全部语句通过
DuckDB 执行
```

> **v2.4 修正：多语句绕过防护**：当前服务端实现中 `Prepare` 失败时会回退到 `CreateDirectQuery`（`duckdb_server.cpp:731`），该路径支持多语句执行。如果审计只检查首条语句，攻击者可构造 `SELECT 1; DROP VIEW orders; COPY ... TO 's3://...'` 绕过白名单。
>
> **审计策略**：`duckdb::Parser::ParseQuery(sql)` 返回 `vector<unique_ptr<SQLStatement>>`，审计层必须遍历**每一条**语句并独立检查。任一语句不合规则整体拒绝，不执行任何部分。这消除了多语句绕过面。

**实现策略**：

> **v2.1 修正**：黑名单绕过面太大（可通过 CTE、子查询、函数别名等绕过），无法真正关闭 RC-04/RC-05。Phase 1 直接实现 AST 级白名单。

| 阶段 | 策略 | 复杂度 | 安全性 |
|------|------|--------|--------|
| **Phase 1** | **AST 白名单**：解析 SQL AST，query 角色仅允许 `SELECT` 且所有 FROM 子句仅引用 `catalog.json` 中注册的 VIEW 名称。admin 角色额外允许 VIEW DDL。拒绝一切其他语句。 | 中 | **高** |
| Phase 4 | **完整 RBAC**：per-user 权限，VIEW 级别访问控制 | 高 | 最高 |

> **AST 解析实现**：DuckDB 自身提供了 SQL parser（`duckdb::Parser`），可在执行前解析 SQL 并检查：
> - 语句类型是否为 SELECT
> - FROM 子句引用的表/视图名是否在已注册列表中
> - 是否包含子查询中的 `read_parquet` / `read_csv` 等表函数调用
> - 是否引用 `duckdb_settings` / `duckdb_secrets` / `pragma_` 等系统函数
>
> 这比字符串匹配（黑名单）可靠得多，因为 AST 已展开所有别名和 CTE。

#### 4.3.2 凭证隐藏（RC-05）

**问题**：S3 凭证通过 `SET s3_access_key_id = '...'` 注入后，可通过 `SELECT * FROM duckdb_settings()` 查询泄露。

**解决方案（多层防护）**：

> **v2.1 修正**：Secret Manager 前置到 Phase 1，从根源消除凭证泄露（而非依赖 SQL 审计层拦截，后者存在绕过风险）。

1. **DuckDB Secret Manager**（**Phase 1，前置**）：使用 Secret Manager 替代 SET 命令注入凭证。Secret Manager 的凭证不通过 `duckdb_settings()` 暴露，从根源消除 RC-05：
   ```sql
   CREATE SECRET minio_secret (
       TYPE S3,
       KEY_ID '${MINIO_ACCESS_KEY}',
       SECRET '${MINIO_SECRET_KEY}',
       ENDPOINT 'minio.internal:9000',
       USE_SSL false,
       URL_STYLE 'path'
   );
   ```
2. **AST 白名单**（Phase 1）：在 SQL 审计层中禁止查询 `duckdb_settings`、`duckdb_secrets`、`pragma_` 等系统函数（双重保护）
3. **MinIO STS 临时凭证**（Phase 4）：使用 Security Token Service 生成短期凭证，过期自动失效

#### 4.3.3 DDL 访问控制（RH-10）

**问题**：任何认证用户可执行 `CREATE VIEW` / `DROP VIEW`，可能破坏 catalog。

**解决方案**：引入两级角色：

| 角色 | 允许操作 | 典型用户 |
|------|---------|---------|
| `query` | SELECT（仅 VIEW） | 业务用户、BI 工具 |
| `admin` | SELECT + VIEW DDL + 系统查询 | DI 服务、运维人员 |

**实现**：

> **v2.1 修正**：仅靠 username 约定区分角色过弱（任何知道 admin username 的人即可提权）。Phase 1 即使用独立密码 + JWT claims 绑定角色。

- **Phase 1**：双用户 + 独立密码 + JWT claims
  - 配置两组凭证：`FLIGHT_PASSWORD`（query 角色）、`FLIGHT_ADMIN_PASSWORD`（admin 角色）
  - 认证中间件根据匹配的密码在 JWT 中注入 `role: "query"` 或 `role: "admin"` claim
  - SQL 审计层从 `ServerCallContext` 读取 JWT role claim 做权限判断
  - DI 使用 admin 凭证连接，业务用户使用 query 凭证
- Phase 4：完整 RBAC + per-user 权限矩阵 + LDAP/OIDC 集成

---

### 4.4 DuckDB 性能调优（MinIO 场景）

#### 关键参数

```sql
-- 内存限制（防止单实例 OOM，根据 Pod 资源限制设定）
SET memory_limit = '2GB';

-- 线程数（与 Pod CPU 限制对齐）
SET threads = 4;

-- S3/MinIO 连接参数（Phase 1 即使用 Secret Manager，见 4.2 / 4.3.2）
-- 以下 SET 仅用于非敏感的连接参数（非凭证）
-- 凭证通过 CREATE SECRET 注入，不使用 SET s3_access_key_id
SET s3_region = 'us-east-1';

-- httpfs 并行度（提升远程 Parquet 扫描吞吐）
SET httpfs_threads = 8;

-- 扩展加载（注意：不要设置 autoinstall = true，见下方说明）
SET autoinstall_known_extensions = false;
SET autoload_known_extensions = true;
```

> **⚠ RH-02 修正**：容器环境中 `LOAD httpfs` 等命令要求扩展已预安装。当前 Dockerfile 已包含 `INSTALL` 步骤，但需确保所有使用的扩展都在构建时预安装。如果容器中扩展不存在且 `autoinstall=false`，`LOAD` 会失败。**Dockerfile 中应显式安装所有需要的扩展**：
> ```dockerfile
> RUN flight_sql_server --install-extensions httpfs,aws,iceberg,icu,json,fts,inet,excel
> # 或在构建阶段通过 DuckDB CLI 安装
> ```

> **⚠ RH-04 修正**：`READONLY` 模式与 catalog 同步（需执行 DDL）互斥。**不使用 DuckDB 的 READONLY 模式**，改用 SQL 审计层（4.3.1 节）实现用户层面的只读保护。DuckDB 实例本身需要可读写（用于 CREATE VIEW 等 DDL）。

#### Parquet 文件组织建议

| 策略 | 效果 | 说明 |
|------|------|------|
| **Hive 分区** | 裁剪不需要的分区目录 | 按日期/区域等高选择性列分区 |
| **行组大小** | 控制在 64-128MB | 过小导致元数据开销，过大导致内存压力 |
| **列排序** | 提升 min/max 过滤效果 | 按常用过滤列排序后写入 |
| **文件数量** | 每个分区 1-10 个文件 | 过多小文件导致元数据开销 |
| **压缩** | Snappy（速度优先）或 ZSTD（压缩率优先） | OLAP 场景推荐 ZSTD |

---

### 4.5 查询结果缓存

Parquet 文件的不可变性使得查询缓存**极其高效**：

#### 缓存策略

```
缓存键：  hash(SQL 文本 + 参数值)
缓存值：  序列化后的 Arrow RecordBatch
失效策略：
  - Parquet 文件集变化（新文件加入 / 文件删除）时失效
  - 可通过 MinIO Event Notification（S3 事件）触发
  - 或定期检查目录的 ETag / 修改时间
TTL：    兜底过期（如 1 小时），防止事件丢失
```

#### 实现层级

```
┌─────────────────────────────────────────┐
│ 查询请求                                 │
│     ↓                                    │
│ [L1: 实例内 LRU 缓存]  ← 命中率最高      │
│     ↓ miss                               │
│ [L2: Redis / Memcached] ← 跨实例共享     │  ← 可选，Phase 3+
│     ↓ miss                               │
│ [DuckDB 查询执行] → MinIO Parquet 扫描   │
│     ↓                                    │
│ 结果写入 L1（+ L2）                       │
└─────────────────────────────────────────┘
```

近期只做 L1（实例内 LRU），简单有效。L2 按需引入。

---

### 4.6 实例生命周期管理

无状态实例可以利用**定期轮替**简化资源泄漏问题：

```cpp
// 应用层自退出（避免 exec livenessProbe，与 RH-07 结论一致）
// 启动时记录时间，同步线程每轮检查存活时长
if (now() - startup_time_ > kMaxInstanceLifetime) {   // 默认 4h
    ARROW_LOG(INFO) << "Max instance lifetime reached, initiating graceful shutdown";
    running_ = false;            // 通知同步线程退出
    server->Shutdown();          // 停止接受新 RPC，等待在途请求完成
    // Shutdown() 返回后 Serve() 退出 → main() 返回 → 进程退出（exit code 0）
    // K8s 检测到容器退出，自动按 Deployment 策略重建 Pod
}
```

> **注意**：`server->Shutdown()` 会使 `server->Serve()` 返回，进而使 `main()` 正常退出（`exit(0)`）。这确保进程退出而非仅停止 gRPC 监听。`/healthz` 在 Shutdown 后不再响应（端口已关闭），不存在"Pod 存活但不服务"的情况。

效果：
- PS 泄漏、事务泄漏、内存碎片，都被实例重启自然清理
- 不替代应用层清理逻辑，但提供安全兜底
- 配合 K8s `maxSurge` / `maxUnavailable` 实现无感轮替

---

### 4.7 gRPC 负载均衡

#### 4.7.1 为什么 L4 就够用

gRPC 基于 HTTP/2，一个 TCP 连接上复用所有请求。常规观点认为 L4（TCP 层）负载均衡对 gRPC 无效——因为所有请求走同一个连接，无法按请求分发。

但 Flight SQL 场景恰好**需要**同一客户端的请求打到同一个实例：

- **Prepared Statement** 存储在实例本地内存中（handle 只在创建它的实例上有效）
- **两阶段查询** `GetFlightInfo` 返回的 Ticket 只在生成它的实例上有效
- **事务** 绑定在特定实例的 DuckDB Connection 上

HTTP/2 的连接复用特性提供了**免费的会话亲和**：

```
1 个 JDBC Connection = 1 个 gRPC Channel = 1 个 TCP 连接
L4 将该 TCP 连接分配到某个 Pod → 该连接存续期间所有 RPC 天然打到同一个 Pod
```

不同客户端的连接被 round-robin 分配到不同实例，负载自然分散。

#### 4.7.2 完整验证链

```
K8s ClusterIP Service（L4, iptables/IPVS round-robin）
  → 每个 TCP 连接固定到一个 Pod
    → gRPC/HTTP2 在单个 TCP 连接上复用所有 RPC
      → JDBC Connection 对应一个 gRPC Channel（一个 TCP 连接）
        → 该 Connection 上的所有操作天然打到同一个 Pod
          → FlightEndpoint.locations 为空（已验证 duckdb_server.cpp:264）
            → DoGet 不新建连接，复用同一 Channel ✓
```

关键代码确认（`duckdb_server.cpp:264-265`）：
```cpp
std::vector<FlightEndpoint> endpoints{FlightEndpoint{{descriptor.cmd},
                                                     {}, std::nullopt, ""}};
//                                                    ^^
//                                         locations 为空 → 客户端复用当前连接
```

#### 4.7.3 各场景行为验证

**正常查询**：
```
Client A (JDBC conn) → TCP → L4 → Instance #1
  prepareStatement   → Instance #1 ✓
  setParameters      → Instance #1 ✓
  executeQuery       → Instance #1 ✓
  close              → Instance #1 ✓
```

**JDBC 连接池（HikariCP 等）**：
```
conn1 → gRPC channel 1 → TCP → Instance #1  (PS 在 #1)
conn2 → gRPC channel 2 → TCP → Instance #3  (PS 在 #3)
conn3 → gRPC channel 3 → TCP → Instance #2  (PS 在 #2)
各连接独立，PS 作用域在各自连接内，不会跨实例 ✓
```

**DI 发送 DDL**：
```
DI (JDBC conn) → TCP → L4 → Instance #2（固定）
  CREATE VIEW orders ...  → Instance #2 执行 + 持久化到 MinIO
  CREATE VIEW customers ... → Instance #2 执行 + 持久化到 MinIO
  其他实例通过 catalog 同步线程自动获取 ✓
```

**实例故障转移**：
```
Instance #2 被 K8s 杀掉
  → 该 Pod 的 TCP 连接断开
  → 受影响客户端的 gRPC Channel 感知到连接失败
  → JDBC 驱动抛出异常（或自动重连）
  → 重连时 L4 将新连接分配到其他存活实例
  → 原 PS / 进行中的查询丢失（需要客户端重建——任何 LB 方案下都一样）
```

#### 4.7.4 方案对比与选择

| 方案 | 额外组件 | 配置量 | 会话亲和 | 负载均衡粒度 | 适用场景 |
|------|---------|--------|---------|------------|---------|
| **K8s Service L4（推荐）** | **无** | **零** | **TCP 连接级（天然）** | 连接级 round-robin | 客户端数远多于实例数 |
| Envoy L7 + ring hash | Envoy Deployment | 高 | Header hash | 请求级 | 需要 per-RPC 调度 |
| Istio DestinationRule | Istio 全家桶 | 很高 | 可配置 | 请求级 | 已有 Istio 基础设施 |

**选择 L4 的理由**：
- 零额外基础设施，K8s 原生能力
- gRPC + HTTP/2 天然提供连接级会话亲和，精确满足 Flight SQL 的有状态需求
- 数万客户端时，连接级 round-robin 的统计均衡性足够
- 如果未来出现少量重客户端导致热点，再升级 L7（渐进策略）

#### 4.7.5 边界条件

| 场景 | 影响 | 是否需要关注 |
|------|------|------------|
| 客户端极少（< 10 个）但查询量大 | 可能某些实例过载 | 当前场景（数万客户端）不适用 |
| gRPC 客户端配置了 `round_robin` LB 策略 | 同一 Channel 的请求可能分散到不同 Pod | 标准 JDBC/ADBC 驱动使用默认 `pick_first`，不会出现 |
| 长时间空闲后连接被回收再重连 | 可能打到不同实例，丢失 PS | 正常行为，客户端需重建 PS |
| 扩容新增 Pod | 已有连接不会迁移到新 Pod | 新连接会被分配到新 Pod，随时间自然均衡 |

---

## 五、修订后的升级路线图

### Phase 1：可运行的多实例架构（3-4 周）

**目标：多实例部署，基础查询能力，VIEW catalog 管理，安全闭环**

> **v2.1 修订**：安全项前置——AST 白名单（替代黑名单）和 Secret Manager 均在 Phase 1 实现，确保上线即安全。DDL 流程改为 Catalog-first CAS。

| 编号 | 任务 | 涉及文件 | 优先级 | 对应审核项 |
|------|------|---------|--------|-----------|
| P1-01 | 修复 `:memory:` 路径处理（跳过 `fs::absolute`） | `flight_sql_library.cpp:270` | **CRITICAL** | RC-01 |
| P1-02 | MinIO/S3 连接配置：DuckDB Secret Manager + 环境变量替换 | `flight_sql_library.cpp` | **CRITICAL** | RC-05, RH-03 |
| P1-03 | Catalog-first DDL：CAS 写入 catalog.json + ETag 条件写入 + 可配置指数退避 + 旧版本归档 | `duckdb_server.cpp`, 新增 `catalog_manager.cpp` | **CRITICAL** | RC-02, RC-03 |
| P1-04 | Catalog 同步线程（独立 Connection + ETag 轮询 + reconcile + watchdog） | 新增 `catalog_manager.cpp` | **CRITICAL** | RC-06, RC-07, RH-13 |
| P1-05 | SQL 审计层：AST 白名单 + 多语句逐条审计 + 票据 handle 映射（含 TTL/容量/一次性消费） | `duckdb_server.cpp`, 新增 `sql_audit.cpp` | **CRITICAL** | RC-04, RC-05 |
| P1-06 | 双用户认证 + JWT role claim（query/admin 独立密码） | `flight_sql_security.cpp`, `duckdb_server.cpp` | **CRITICAL** | RH-10 |
| P1-07 | HTTP 健康检查端点（`/healthz` + `/ready` 基于 4 条件 `IsReady()`） | 新增 `health_check.cpp`, K8s YAML | **HIGH** | RH-07, RC-06 |
| P1-08 | K8s Deployment + Service + PDB（反亲和 + 拓扑分散 + startupProbe） | 新增 `k8s/` | **HIGH** | RH-08, RH-09 |
| P1-09 | Dockerfile 预安装 DuckDB 扩展 | `Dockerfile`, `Dockerfile-slim.ci` | **HIGH** | RH-02 |
| P1-10 | DuckDB 资源限制参数化（memory_limit, threads） | `flight_sql_library.cpp` | **MEDIUM** | — |
| P1-11 | Q9 验证 + fallback：若 MinIO 不支持 `If-Match`，实现 leader election 单写方案（见 4.1.6） | `catalog_manager.cpp`, K8s Lease | **CRITICAL** | Q9 |

### Phase 2：可靠 + 可观测（2-3 周）

**目标：生产可运维，查询缓存，安全加固**

> **v2.1 修订**：Secret Manager 和 AST 白名单已前置到 Phase 1，本阶段聚焦可观测性和资源治理。

| 编号 | 任务 | 涉及文件 | 优先级 | 对应审核项 |
|------|------|---------|--------|-----------|
| P2-01 | Prometheus metrics endpoint | 新增 `metrics.cpp`, `flight_sql_library.cpp` | **CRITICAL** | — |
| P2-02 | 核心指标：请求计数/延迟/错误率/PS 数量/MinIO 延迟/catalog 版本 | 各 server 文件 | **CRITICAL** | — |
| P2-03 | 结构化 JSON 日志 + 请求 correlation ID | `flight_sql_library.cpp`, 所有 server 文件 | **HIGH** | — |
| P2-04 | 查询结果缓存 L1（实例内 LRU） | `duckdb_server.cpp` | **HIGH** | — |
| P2-05 | 认证限流（令牌桶，5 次失败锁 5 分钟） | `flight_sql_security.cpp` | **HIGH** | RH-12 |
| P2-06 | 常量时间密码比较 | `flight_sql_security.cpp` | **HIGH** | — |
| P2-07 | PS TTL（30min）+ 最大数量（10000）+ 后台清理 | `duckdb_server.cpp` | **HIGH** | — |
| P2-08 | 事务 idle timeout（5min 自动 ROLLBACK） | `duckdb_server.cpp` | **MEDIUM** | — |
| P2-09 | 超时监控线程池化（单线程 + priority_queue） | `duckdb_server.cpp` | **MEDIUM** | — |
| P2-10 | JWT SECRET_KEY 通过 K8s Secret 统一管理 | `flight_sql_security.cpp`, K8s YAML | **HIGH** | RH-11 |
| P2-11 | CI 集成测试 + 镜像漏洞扫描 + 镜像 digest 固定 | `.github/workflows/` | **HIGH** | — |

### Phase 3：弹性 + 热更新（2-3 周）

**目标：自动扩缩，VIEW 热更新，完善运维工具**

> 审核后变更：HPA 增加自定义 metrics，新增 Ingress 配置。

| 编号 | 任务 | 涉及文件 | 优先级 | 对应审核项 |
|------|------|---------|--------|-----------|
| P3-01 | Helm Chart（参数化多环境部署） | 新增 `helm/` | **HIGH** | — |
| P3-02 | HPA 自动扩缩（CPU + memory 基础；Phase 3 追加自定义 metrics） | `k8s/hpa.yaml` | **HIGH** | RH-06 |
| P3-03 | ~~已合并至 P1-03~~ DDL 冲突可视化：重试计数 metrics + 冲突告警 | `catalog_manager.cpp`, Grafana | **MEDIUM** | RH-05 |
| P3-04 | 实例定期轮替（maxLifetime + 优雅退出） | K8s 配置 + 应用逻辑 | **MEDIUM** | — |
| P3-05 | 连接池（实例内 DuckDB Connection Pool） | `duckdb_server.cpp` | **MEDIUM** | — |
| P3-06 | 锁优化（shared_mutex） | `duckdb_server.cpp` | **MEDIUM** | — |
| P3-07 | Grafana Dashboard JSON | 新增 `monitoring/` | **MEDIUM** | — |
| P3-08 | AlertManager 告警规则 | 新增 `monitoring/` | **MEDIUM** | — |
| P3-09 | 运维 Runbook（部署/监控/故障排查） | 新增 `docs/operations/` | **MEDIUM** | — |
| P3-10 | Ingress / 外部访问配置（gRPC-compatible） | `k8s/ingress.yaml` | **MEDIUM** | RH-14 |
| P3-11 | 集群级认证限流（Redis 计数器） | `flight_sql_security.cpp` | **MEDIUM** | RH-12 |

### Phase 4：精细化治理（按需）

**目标：多租户、权限、高级优化**

| 编号 | 任务 | 描述 | 优先级 | 对应审核项 |
|------|------|------|--------|-----------|
| P4-01 | 完整 RBAC 权限体系 | per-user VIEW 级读权限控制 | **HIGH** | RH-10 |
| P4-02 | 查询队列 + 优先级 | 资源组隔离，防止大查询饿死小查询 | **HIGH** | — |
| P4-03 | 审计日志 | 记录所有认证、查询操作到结构化日志 | **MEDIUM** | — |
| P4-04 | 查询缓存 L2（Redis 跨实例共享） | 提升缓存命中率 | **MEDIUM** | — |
| P4-05 | Per-user 并发 / QPS 限制 | 防止单用户耗尽资源 | **MEDIUM** | — |
| P4-06 | JWT 密钥轮转 | 多密钥支持 + 自动轮转 | **MEDIUM** | RH-11 |
| P4-07 | OpenTelemetry 分布式追踪 | 查询链路端到端追踪 | **LOW** | — |
| P4-08 | MinIO Event 驱动缓存失效 | 替代定期轮询，实时感知数据变更 | **LOW** | — |
| P4-09 | MinIO STS 临时凭证 | 短期凭证自动失效，替代长期 access key | **LOW** | RC-05 |

---

## 六、Kubernetes 部署参考架构

### 6.1 Deployment

> 以下 YAML 已根据专家审核修订，修复项标注为 `# [RX-XX]`。

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: flight-sql-server
  labels:
    app: flight-sql-server
    app.kubernetes.io/name: flight-sql-server
    app.kubernetes.io/component: query-engine
spec:
  replicas: 3
  selector:
    matchLabels:
      app: flight-sql-server
  template:
    metadata:
      labels:
        app: flight-sql-server
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "9090"
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 1000
        fsGroup: 1000
      terminationGracePeriodSeconds: 60  # 给正在执行的查询时间完成
      # [RH-09] Pod 反亲和：确保实例分布在不同节点
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 100
              podAffinityTerm:
                labelSelector:
                  matchExpressions:
                    - key: app
                      operator: In
                      values:
                        - flight-sql-server
                topologyKey: kubernetes.io/hostname
      # [v2.1] 拓扑分散：跨可用区均匀分布
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: topology.kubernetes.io/zone
          whenUnsatisfiable: ScheduleAnyway
          labelSelector:
            matchLabels:
              app: flight-sql-server
      containers:
        - name: flight-sql
          image: voltrondata/flight-sql:latest-slim
          ports:
            - containerPort: 31337
              name: grpc
            - containerPort: 9090
              name: metrics
            - containerPort: 8080        # [RH-07] 健康检查专用 HTTP 端点
              name: health
          resources:
            requests:
              memory: "2Gi"
              cpu: "2000m"
            limits:
              memory: "4Gi"
              cpu: "4000m"
          env:
            - name: FLIGHT_PASSWORD
              valueFrom:
                secretKeyRef:
                  name: flight-sql-secrets
                  key: password
            - name: FLIGHT_ADMIN_PASSWORD   # [RH-10] 管理员密码（DI 使用）
              valueFrom:
                secretKeyRef:
                  name: flight-sql-secrets
                  key: admin-password
            - name: MINIO_ACCESS_KEY
              valueFrom:
                secretKeyRef:
                  name: minio-credentials
                  key: access-key
            - name: MINIO_SECRET_KEY
              valueFrom:
                secretKeyRef:
                  name: minio-credentials
                  key: secret-key
            - name: DATABASE_FILENAME
              value: ":memory:"
            # [RH-04] 不使用 READONLY 模式（与 catalog DDL 互斥），用 SQL 审计层替代
            - name: QUERY_TIMEOUT
              value: "300"
            - name: LOG_LEVEL
              value: "info"
            - name: INIT_SQL_COMMANDS
              # [RC-05] 使用 Secret Manager 而非 SET（凭证不暴露于 duckdb_settings()）
              value: >-
                CREATE SECRET minio_secret (
                  TYPE S3,
                  KEY_ID '${MINIO_ACCESS_KEY}',
                  SECRET '${MINIO_SECRET_KEY}',
                  ENDPOINT 'minio.storage:9000',
                  USE_SSL false,
                  URL_STYLE 'path'
                );
                SET memory_limit='2GB';
                SET threads=4;
            # Catalog 同步配置
            - name: CATALOG_S3_PATH
              value: "s3://warehouse/_catalog"
            - name: CATALOG_SYNC_INTERVAL_SEC
              value: "10"
            # [L1] CAS 重试配置（借鉴 DuckLake 可配置退避）
            - name: CATALOG_MAX_RETRY
              value: "5"                # CAS 最大重试次数（默认 5）
            - name: CATALOG_RETRY_WAIT_MS
              value: "100"              # 首次退避等待（默认 100ms）
            - name: CATALOG_RETRY_BACKOFF
              value: "2.0"              # 退避倍数（默认 2.0：100→200→400→800ms）
          volumeMounts:
            - name: tls-certs
              mountPath: /tls
              readOnly: true
          # [RH-07] 改为 HTTP 健康检查端点，不暴露密码
          livenessProbe:
            httpGet:
              path: /healthz
              port: health
            initialDelaySeconds: 10
            periodSeconds: 30
            timeoutSeconds: 5
          # [RC-06] readinessProbe 检查 catalog 已加载
          readinessProbe:
            httpGet:
              path: /ready    # 内部检查: sync_alive && initial_sync_done_ && !mark_not_ready_ && 心跳 < sync_interval × 6
              port: health
            initialDelaySeconds: 5
            periodSeconds: 10
            timeoutSeconds: 5
          startupProbe:       # 首次启动宽限（等待首次 catalog 同步）
            httpGet:
              path: /ready
              port: health
            failureThreshold: 30
            periodSeconds: 2  # 最多等 60s 完成首次同步
      # 无需 initContainer：catalog 由 Flight SQL 内置同步线程在启动时自动从 MinIO 加载
      volumes:
        - name: tls-certs
          secret:
            secretName: flight-sql-tls
---
# L4 ClusterIP Service —— gRPC + HTTP/2 天然提供连接级会话亲和
# 无需 Envoy/Istio 等 L7 代理（详见 4.7 节分析）
apiVersion: v1
kind: Service
metadata:
  name: flight-sql-server
spec:
  type: ClusterIP
  ports:
    - port: 31337
      targetPort: 31337
      protocol: TCP
      name: grpc
    - port: 9090
      targetPort: 9090
      protocol: TCP
      name: metrics
  selector:
    app: flight-sql-server
---
# [RH-08] PodDisruptionBudget：3 副本场景至少保留 2 个可用
# v2.1: minAvailable: 2（而非 1），维护窗口最多同时失去 1 个副本
apiVersion: policy/v1
kind: PodDisruptionBudget
metadata:
  name: flight-sql-server
spec:
  minAvailable: 2
  selector:
    matchLabels:
      app: flight-sql-server
---
# [RH-06] HPA：增加自定义 metrics 支持（CPU 仅作为基础指标）
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: flight-sql-server
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: flight-sql-server
  minReplicas: 2
  maxReplicas: 20
  metrics:
    - type: Resource
      resource:
        name: cpu
        target:
          type: Utilization
          averageUtilization: 70
    - type: Resource
      resource:
        name: memory
        target:
          type: Utilization
          averageUtilization: 80
    # Phase 3 追加自定义 metrics（需 Prometheus Adapter，见 P3-02）
    # - type: Pods
    #   pods:
    #     metric:
    #       name: flight_sql_active_queries
    #     target:
    #       type: AverageValue
    #       averageValue: "50"
  behavior:
    scaleDown:
      stabilizationWindowSeconds: 300   # 缩容冷却 5 分钟，避免频繁抖动
      policies:
        - type: Pods
          value: 1
          periodSeconds: 60             # 每分钟最多缩 1 个 Pod
```

### 6.2 外部访问（RH-14）

> 如需集群外部访问，添加 gRPC 兼容的 Ingress：

```yaml
# 示例：nginx-ingress with gRPC backend protocol
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: flight-sql-server
  annotations:
    nginx.ingress.kubernetes.io/backend-protocol: "GRPC"
    nginx.ingress.kubernetes.io/ssl-redirect: "true"
    # 会话亲和：同一客户端的请求打到同一 Pod（PS/事务绑定实例）
    nginx.ingress.kubernetes.io/upstream-hash-by: "$remote_addr"
    # 或使用 cookie 亲和（适合多 NAT 出口场景）：
    # nginx.ingress.kubernetes.io/affinity: "cookie"
    # nginx.ingress.kubernetes.io/session-cookie-name: "FLIGHT_AFFINITY"
    # nginx.ingress.kubernetes.io/session-cookie-max-age: "3600"
spec:
  ingressClassName: nginx
  tls:
    - hosts:
        - flight-sql.example.com
      secretName: flight-sql-ingress-tls
  rules:
    - host: flight-sql.example.com
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: flight-sql-server
                port:
                  number: 31337
```

> **注意**：gRPC 通过 Ingress 时，L7 代理会终止 TCP 连接。此时 L4 会话亲和不再生效。Nginx Ingress 需配置 `upstream-hash-by` 或使用 `session-cookie-*` 注解实现会话亲和。对于简单场景，建议使用 NodePort 或 LoadBalancer 类型 Service 直接暴露 L4。

---

## 七、性能模型估算

> **⚠ RH-01 修正**：原估算未充分考虑远程 Parquet over S3 的网络延迟和元数据开销。以下数据已下调并区分冷查询（首次，无缓存）和热查询（Parquet 元数据已缓存）。

### 7.1 单实例容量（4 CPU / 4GB 内存）

| 查询类型 | 冷查询 QPS | 热查询 QPS | 主要瓶颈 |
|----------|-----------|-----------|---------|
| 简单聚合（单 Parquet 文件，< 100MB） | 5-15 | 20-50 | MinIO 延迟（冷）/ CPU（热） |
| 中等查询（多文件 JOIN，100MB-1GB 扫描） | 1-5 | 5-15 | MinIO 网络 + CPU |
| 大扫描（> 1GB 数据扫描） | 0.5-2 | 1-3 | MinIO 网络带宽 |
| 元数据查询（GetTables, GetSchemas） | 100-200 | 200+ | 极轻量 |

> **关键因素**：
> - MinIO 同网段延迟 ~1-5ms，跨可用区 ~10-50ms
> - Parquet 首次打开需读取 footer 元数据（每文件 1 次 round-trip）
> - `hive_partitioning=true` 时 DuckDB 会列出分区目录（S3 LIST 操作较慢）
> - DuckDB 会缓存 Parquet 元数据，热查询性能显著优于冷查询

### 7.2 多实例线性扩展

| 实例数 | 预估总 QPS（中等查询，热） | 预估并发用户 |
|--------|--------------------------|-------------|
| 3 | 15-45 | 150-450 |
| 10 | 50-150 | 500-1,500 |
| 20 | 100-300 | 1,000-3,000 |
| 50 | 250-750 | 2,500-7,500 |

> 前提：MinIO 集群吞吐不成为瓶颈（MinIO 本身可横向扩展）。
> 实际数据应通过 Phase 1 结束后的基线测试校准（见十、下一步行动）。

### 7.3 查询缓存加速

假设 30% 查询命中 L1 缓存（热点查询重复率），有效 QPS 提升 ~1.4x。
对于高重复率场景（BI 面板固定查询），缓存命中率可达 70-80%，QPS 提升 ~3x。

### 7.4 性能优化建议

| 优化手段 | 预估效果 | 阶段 |
|----------|---------|------|
| MinIO 与 Flight SQL 部署在同一网段 | 延迟降低 5-10x | 基础设施 |
| Parquet 文件按查询模式预排序 | 减少 30-50% 扫描量 | 数据工程 |
| Hive 分区裁剪（日期/区域） | 减少 50-90% 扫描量 | 数据工程 |
| L1 查询缓存 | QPS 提升 1.4-3x | Phase 2 |
| httpfs_threads 调优 | 并行下载提升 2-4x | Phase 1 |

---

## 八、与原方案差异总结

| 维度 | 原方案 v1 | 新方案 v2 | 变化说明 |
|------|----------|----------|---------|
| **总复杂度** | 高 | **降低 ~40%** | 消除读写分离、数据同步 |
| **Phase 1 重点** | 连接池(CRITICAL) | 多实例部署 + catalog 同步 | 重心从单实例优化转向分布式编排 |
| **Phase 3 重点** | 读写分离 + rsync | HPA + catalog 热刷新 | 大幅简化 |
| **Phase 4** | 可插拔后端 | RBAC + 查询治理 | 不再需要换引擎 |
| **连接池优先级** | CRITICAL | MEDIUM（Phase 3） | 多实例分摊并发 |
| **查询缓存优先级** | LOW（Phase 4） | **HIGH（Phase 2）** | Parquet 不可变，缓存价值极高 |
| **Catalog 管理** | DuckDB 文件内 | Flight SQL DDL 自管理 + MinIO 持久化 | 集群自治，无外部依赖 |
| **新增关注点** | — | DDL 集群传播、MinIO 调优、SQL 安全层 | 新架构引入的问题 |
| **安全层** | 无 | SQL 审计（黑名单→白名单）+ 两级角色 | 审核后新增，阻止越权读取 |
| **移除的关注点** | 读写分离、rsync、文件锁 | — | 不再存在 |

---

## 九、待深入讨论的开放问题

| 编号 | 问题 | 影响决策 | 状态 |
|------|------|---------|------|
| Q1 | ~~VIEW 变更频率如何？~~ | ~~决定 catalog 同步方案~~ | **已解决**：DDL 自管理方案与频率无关 |
| Q2 | DI 除了 CREATE VIEW 外，是否还通过 Flight SQL 执行其他 DDL/DML（如 INSERT）？ | 决定 SQL 审计层白名单范围 | 待确认 |
| Q3 | MinIO 与 Flight SQL 是否在同一内网？网络延迟预期？ | 直接影响性能模型精度（见 7.1 节修正） | 待确认 |
| Q4 | 数据规模：总数据量 / 单表最大 / Parquet 文件数量？ | 影响 DuckDB 内存配置和实例规格 | 待确认 |
| Q5 | 客户端类型：JDBC/ODBC 工具 vs 自研应用？ | 影响 SQL 兼容性需求和 PS 使用模式 | 待确认 |
| Q6 | 多租户需求：是否需要不同用户看到不同 VIEW？ | 影响 Phase 4 RBAC 设计 | 待确认 |
| Q7 | MinIO 是否已有事件通知（S3 Event Notification）？ | 影响缓存失效策略 | 待确认 |
| Q8 | DI 创建 VIEW 后是否期望立即可查询（强一致），还是可接受秒级延迟（最终一致）？ | 影响同步间隔和 DDL 返回时机 | 待确认 |
| Q9 | MinIO 版本是否支持 `If-Match` 条件写入？ | 影响 OCC 实现方式（RH-05）：ETag vs 分布式锁 | **新增**（审核） |
| Q10 | 是否需要集群外部访问（Ingress），还是仅集群内部通过 ClusterIP？ | 影响 L4 会话亲和是否足够（RH-14） | **新增**（审核） |
| Q11 | DI 的 JDBC 连接是长连接还是短连接？ | 影响 DDL 实例亲和性：长连接 DDL 总打到同一实例（降低冲突），短连接随机分配 | **新增**（审核） |

---

## 十、下一步行动

1. **修复 RC-01 阻塞项**：`flight_sql_library.cpp:270` 对 `:memory:` 跳过 `fs::absolute()`（立即可做，5 行代码）
2. **验证 Q9**：确认 MinIO 版本是否支持 `PutObject If-Match`（决定 CAS vs leader election）
3. **对齐开放问题 Q2-Q11**（确定场景细节）
4. **Phase 1 原型验证**（按优先级顺序）：
   - a. DuckDB `:memory:` + Secret Manager + MinIO S3 连接
   - b. `catalog.json` CAS 写入 + ETag 轮询 + reconcile（含 DROP VIEW 传播）
   - c. DuckDB Parser AST 白名单 PoC
   - d. HTTP `/healthz` + `/ready`（基于 4 条件 `IsReady()`）
5. **性能基线测试**（单实例 TPC-H on MinIO Parquet，校准第七节性能模型）
6. **安全审计**（验证 AST 白名单：尝试各种绕过路径——CTE、子查询、函数别名等）

---

## 附录 A：审核项与修复对照表

> v2.1 更新：反映 Catalog-first CAS、AST 白名单前置、Secret Manager 前置等修订。

| 审核编号 | 严重度 | 问题 | v2.1 修复方案 | 路线图编号 |
|---------|--------|------|-------------|-----------|
| RC-01 | CRITICAL | `:memory:` 路径被 `fs::absolute()` 破坏 | 1.3：跳过 `fs::absolute` | P1-01 |
| RC-02 | CRITICAL | Catalog 写入非原子 | 4.1.3：单对象 `catalog.json` + ETag 变更检测 | P1-03 |
| RC-03 | CRITICAL | DDL 本地执行后持久化失败 | 4.1.3：Catalog-first CAS，MinIO 成功才本地 reconcile | P1-03 |
| RC-04 | CRITICAL | 任意 SQL 执行无限制 | 4.3.1：Phase 1 AST 白名单（DuckDB Parser） | P1-05 |
| RC-05 | CRITICAL | S3 凭证通过 `duckdb_settings()` 泄露 | 4.3.2：Phase 1 Secret Manager + AST 白名单双重保护 | P1-02, P1-05 |
| RC-06 | CRITICAL | 新 Pod catalog 未加载即接收流量 | 4.1.3：4 条件 `IsReady()`（sync 存活 + 首次同步 + 未降级 + 心跳） | P1-04, P1-07 |
| RC-07 | CRITICAL | Catalog 同步与用户查询冲突 | 4.1.3：独立 Connection + reconcile（含 DROP 传播） | P1-04 |
| RH-01 | HIGH | 性能估算偏乐观 | 7.1-7.4：冷/热区分，下调 5-10x | — |
| RH-02 | HIGH | Extension LOAD 无 INSTALL 失败 | 4.4：Dockerfile 预安装 | P1-09 |
| RH-03 | HIGH | INIT_SQL 不支持 `${VAR}` | 4.2：环境变量替换 | P1-02 |
| RH-04 | HIGH | READONLY 与 catalog DDL 互斥 | 4.4：SQL 审计层替代 READONLY | P1-05 |
| RH-05 | HIGH | S3 OCC 无实现路径 | 4.1.4：MinIO ETag CAS，备选 leader election | P1-03 |
| RH-06 | HIGH | CPU-only HPA 不适合 OLAP | 6.1：多指标 HPA | P3-02 |
| RH-07 | HIGH | exec probe 暴露密码 | 6.1：HTTP `/healthz` 端点 | P1-07 |
| RH-08 | HIGH | PDB `minAvailable` 过低 | 6.1：`minAvailable: 2` | P1-08 |
| RH-09 | HIGH | 无 Pod 反亲和 | 6.1：podAntiAffinity + topologySpread | P1-08 |
| RH-10 | HIGH | DDL 无访问控制 | 4.3.3：双密码 + JWT role claim | P1-06 |
| RH-11 | HIGH | JWT 密钥无轮转 | Phase 2 K8s Secret | P2-10, P4-06 |
| RH-12 | HIGH | 限流 per-instance | Phase 2/3 | P2-05, P3-11 |
| RH-13 | HIGH | 同步线程无存活监控 | 4.1.3：watchdog 心跳 | P1-04 |
| RH-14 | HIGH | 无外部访问路径 | 6.2：gRPC Ingress（注意 L7 会话亲和） | P3-10 |

### 附录 B：v2.1 二次审核修复项

| 编号 | 严重度 | 问题 | v2.1 修复 |
|------|--------|------|----------|
| V21-01 | CRITICAL | "单对象原子写"实际仍是双对象协议 | 移除 `version` 文件，统一用 `catalog.json` ETag |
| V21-02 | CRITICAL | `CREATE OR REPLACE VIEW` 不传播 DROP VIEW | reconcile 算法显式删除 catalog 中不存在的 VIEW |
| V21-03 | CRITICAL | DDL 回滚（DROP 的 pre-image）不可靠 | Catalog-first：CAS 成功才 reconcile，无需回滚 |
| V21-04 | HIGH | `local_version_ > 0` 让空 catalog 首次部署永不就绪 | 改用 `initial_sync_done_` 标志 |
| V21-05 | HIGH | 黑名单 SQL 审计绕过面过大 | Phase 1 直接上 DuckDB Parser AST 白名单 |
| V21-06 | HIGH | username 约定的角色绑定过弱 | 双密码 + JWT role claim |
| V21-07 | MEDIUM | PDB `minAvailable: 1` HA 偏弱 | `minAvailable: 2` + topologySpreadConstraints |

### 附录 C：v2.2 三次审核修复项

| 编号 | 严重度 | 问题 | v2.2 修复 |
|------|--------|------|----------|
| V22-01 | CRITICAL | CAS 先提交再验证，坏 catalog 成为全局真相 | 4.1.3：三阶段安全保证——预验证（临时连接 dry-run）→ CAS 提交 → 本地 reconcile（降级语义） |
| V22-02 | HIGH | 空 catalog 首次创建的 CAS 缺少 `If-None-Match: *` | 4.1.3：Bootstrap 协议——404 时用 `If-None-Match: *` 创建空 catalog，412 则 GET 已有 |
| V22-03 | HIGH | Secret Manager 说明与旧 `SET s3_*` 示例冲突 | 4.2 + 6.1 K8s YAML：统一改为 `CREATE SECRET`，添加不用 SET 的说明 |
| V22-04 | MEDIUM | 残留旧术语（DDL回滚、views.sql、catalog_sync.cpp、readiness 注释） | 全文清理：DDL回滚→Catalog-first CAS、views.sql→catalog.json、统一为 catalog_manager.cpp、readiness 改为 initial_sync_done_ |
| V22-05 | MEDIUM | VIEW DDL 在事务内执行的语义不明确 | 4.1.3：DDL 伪代码显式检查 `transaction_id`，非空时拒绝 VIEW DDL |

### 附录 D：v2.3 四次审核修复项

| 编号 | 严重度 | 问题 | v2.3 修复 |
|------|--------|------|----------|
| V23-01 | CRITICAL | 预验证 `TryReconcile` 实际修改本地 DB，非真正 dry-run | 4.1.3：`BEGIN TRANSACTION` → reconcile → `ROLLBACK` 事务包裹，确保预验证无副作用 |
| V23-02 | CRITICAL | SQL 审计仅覆盖 ad-hoc 入口，PreparedStatement 路径可绕过 | 4.3.1：审计覆盖 4 个入口（GetFlightInfoStatement、DoPutCommandStatementUpdate、**CreatePreparedStatement**、DoPutPreparedStatementUpdate），PS 在创建时即审计 |
| V23-03 | HIGH | `mark_not_ready_` 未接入 `IsReady()`，降级语义不闭环 | 4.1.3：`IsReady()` 增加 `!mark_not_ready_` 条件；同步线程 reconcile 成功后清除标志恢复就绪 |
| V23-04 | HIGH | Reconcile SQL 拼接未做标识符安全处理，注入/语法错误风险 | 4.1.3：新增 `QuoteIdentifier()` 函数，VIEW 名用 SQL 标准双引号包裹+转义 |
| V23-05 | MEDIUM | RH-03 路线图映射错误（指向 P1-05 而非 P1-02） | 〇节 HIGH 表：RH-03 修正映射到 P1-02 |

### 附录 E：v2.4 五次审核修复项

| 编号 | 严重度 | 问题 | v2.4 修复 |
|------|--------|------|----------|
| V24-01 | HIGH | 多语句绕过：审计只查首条语句，尾部语句可逃逸 | 4.3.1：审计层使用 `duckdb::Parser` 解析后遍历 **每条** 语句逐一检查，任一不合规则整体拒绝 |
| V24-02 | MEDIUM | 降级路径 read-after-write 描述偏乐观（已有连接不受 readiness 摘除影响） | 4.1.3：明确区分正常路径（保证）vs 降级路径（不保证，已有连接短暂窗口），增加缓解措施说明 |
| V24-03 | MEDIUM | DDL 路径与同步线程并发 ReconcileLocal 无串行化 | 4.1.3：新增 `catalog_mutex_` 互斥锁，DDL 步骤 5 和同步线程 reconcile 均持锁执行。预验证（步骤 3）在独立连接+事务中，不需持锁 |

### 附录 F：v2.5 六次审核修复项

| 编号 | 严重度 | 问题 | v2.5 修复 |
|------|--------|------|----------|
| V25-01 | CRITICAL | `DoGetStatement` 票据含 SQL 明文，客户端可伪造绕过审计 | 4.3.1：推荐方案 A（服务端 handle 映射，ticket 不含 SQL），备选方案 B（HMAC 签名）。两种方案均在 `DoGetStatement` 增加角色校验兜底。P1-05 增加票据防伪任务 |
| V25-02 | HIGH | `ReconcileLocal` 逐条执行无事务包裹，失败时本地 catalog 半更新 | 4.1.3：ReconcileLocal 用 `BEGIN`/`COMMIT` 事务包裹，失败 `ROLLBACK`，返回 Status 供调用方判断 |
| V25-03 | MEDIUM | RH-08 HIGH 表仍写 `minAvailable: 1`（应为 2） | 〇节 HIGH 表：修正为 `minAvailable: 2` |

### 附录 G：v2.6 七次审核修复项

| 编号 | 严重度 | 问题 | v2.6 修复 |
|------|--------|------|----------|
| V26-01 | HIGH | `statement_cache_` 无 TTL/容量/一次性消费，内存增长与重放风险 | 4.3.1：一次性消费（erase after get）+ TTL 300s + 容量上限 10000 + 复用 CleanupExpiredResources 清理。P1-05 明确包含生命周期治理 |
| V26-02 | MEDIUM | 票据防伪 A/B 二选一表述导致实现分叉 | 4.3.1：确定方案 A（handle 映射）为唯一落地方案，方案 B（HMAC）降级为弃用备选。入口表和 P1-05 统一为 handle 映射 |

### 附录 H：v2.7 八次审核修复项

| 编号 | 严重度 | 问题 | v2.7 修复 |
|------|--------|------|----------|
| V27-01 | CRITICAL | 同步线程未检查 `ReconcileLocal` 返回 Status，失败时误标恢复 | 同步线程显式检查 Status：失败时不更新 `local_catalog_`/`last_etag`/`mark_not_ready_`，下一轮自动重试 |
| V27-02 | HIGH | 预验证外层 BEGIN/ROLLBACK 与 `ReconcileLocal` 内层事务嵌套冲突 | 拆分为 `ReconcileCore`（纯 DDL，无事务）+ `ReconcileLocal`（包裹 BEGIN/COMMIT）。预验证调用 `ReconcileCore`，外层自行管理事务 |
| V27-03 | MEDIUM | YAML readiness 注释不完整（缺 `!mark_not_ready_` 和心跳条件） | 注释更新为完整的 4 条件：`sync_alive && initial_sync_done_ && !mark_not_ready_ && 心跳 < sync_interval × 6` |

### 附录 I：v2.8 九次审核修复项

| 编号 | 严重度 | 问题 | v2.8 修复 |
|------|--------|------|----------|
| V28-01 | HIGH | 同步失败时 `last_sync_time_` 仍刷新且无连续失败计数，实例可长期保持 Ready 服务陈旧视图 | 引入 `consecutive_failures` 计数器（阈值 `kMaxConsecutiveFailures=3`），达到阈值置 `mark_not_ready_=true`；`last_sync_time_` 仅在成功或 ETag 未变时刷新 |
| V28-02 | MEDIUM | `DoGetStatement` 伪代码锁作用域过大，覆盖了 SQL 执行阶段 | 缩窄锁范围：`cache_mutex_` 仅保护 cache find+erase，释放后再执行 SQL |
| V28-03 | MEDIUM | 票据绑定仅按 `role`，同角色用户可横向复用 ticket | 改为绑定 `sub`（JWT user_id）+ `role`，`DoGetStatement` 校验 `current_sub != entry.sub \|\| current_role != entry.role` |

### 附录 J：v2.9 十次审核修复项

| 编号 | 严重度 | 问题 | v2.9 修复 |
|------|--------|------|----------|
| V29-01 | CRITICAL | `ReconcileLocal` 中 `ARROW_RETURN_NOT_OK` 绕过 `ROLLBACK`（早返回跳过事务清理） | 改为显式 `auto status = ReconcileCore(...)` + `if (!status.ok()) { ROLLBACK; return; }`，catch 块保持不变 |
| V29-02 | HIGH | 同步线程伪代码缺少 404 bootstrap 分支（与文档声明不一致，新集群无法就绪） | `HeadS3Object` 返回 `NotFound` 时显式执行 bootstrap：创建空 catalog + `If-None-Match:*`，412 则回读 |
| V29-03 | HIGH | 预验证 `BEGIN` 后 `ReconcileCore` 若抛异常，`ROLLBACK` 不保证执行 | 引入 RAII `MakeScopeGuard` 包裹 ROLLBACK，保证正常/错误/异常三条路径均回滚 |
| V29-04 | MEDIUM | `DoGetStatement` 先 erase 再鉴权，错误身份可"抢票作废"导致 DoS | 改为先校验 `sub+role`，通过后再 erase 消费 |
| V29-05 | MEDIUM | `ReadCatalogFromMinIO()` 返回契约不一致（DDL 路径用 tuple，同步线程用单值） | 统一为 `Result<CatalogWithETag>`，所有调用点均使用结构化绑定 `auto [catalog, etag]` |
| V29-06 | MEDIUM | `/ready` 语义在 RC-06、P1-07、下一步行动、readiness 注释中仍残留旧描述 `initial_sync_done` | 全部更新为"4 条件 `IsReady()`"一致表述 |

### 附录 K：v2.10 十一次审核修复项

| 编号 | 严重度 | 问题 | v2.10 修复 |
|------|--------|------|----------|
| V210-01 | HIGH | 404 bootstrap 不论成功/412/失败都设 `initial_sync_done_=true`，提前就绪 | 按结果分支：成功→就绪；412→GET+reconcile 成功才就绪；其他错误→计入 `consecutive_failures`，保持 not-ready |
| V210-02 | MEDIUM | `ReconcileLocal` 的 `BEGIN TRANSACTION` 在 `try` 块外，抛异常绕过错误处理 | `BEGIN` 移入 `try`，catch 中 best-effort `ROLLBACK`（内层再 `try/catch` 吞异常） |
| V210-03 | MEDIUM | 附录 A RC-06 仍写 `initial_sync_done_` 标志，与正文 4 条件不一致 | 更新为"4 条件 `IsReady()`"一致表述 |

### 附录 L：v2.11 十二次审核修复项

| 编号 | 严重度 | 问题 | v2.11 修复 |
|------|--------|------|----------|
| V211-01 | MEDIUM | 404 bootstrap 成功分支写入 `local_catalog_` 等共享状态未持锁，与普通同步分支不一致 | 成功分支加 `std::lock_guard<std::mutex> lock(catalog_mutex_)` 保护共享状态写入 |
| V211-02 | MEDIUM | 404→412→GET+reconcile 成功后未清 `mark_not_ready_`，降级恢复路径不完整 | 412 成功分支加 `mark_not_ready_ = false`；bootstrap 成功分支同步加入（与普通同步一致） |
| V211-03 | LOW | 普通同步成功后 `last_etag = new_etag`（HEAD 的值），与实际 GET 的 `fetched_etag` 不一致 | 改为 `last_etag = fetched_etag`，锚定实际应用的快照版本 |

### 附录 M：v2.12 十三次审核修复项

| 编号 | 严重度 | 问题 | v2.12 修复 |
|------|--------|------|----------|
| V212-01 | HIGH | 预验证 `rollback_guard` 生命周期跨越 CAS 和本地 ReconcileLocal，事务回滚过晚 | 将预验证（`validate_conn` + `BEGIN` + `guard` + `ReconcileCore`）包裹在独立 `{}` 作用域内，guard 在 `}` 处析构完成 ROLLBACK，再进入步骤 4 CAS |

### 附录 N：v2.13 十四次审核修复项

| 编号 | 严重度 | 问题 | v2.13 修复 |
|------|--------|------|----------|
| V213-01 | HIGH | 404 bootstrap 成功分支假设"本地一定空"，运行中 catalog 被删时本地残留旧 VIEW | 成功分支执行 `ReconcileLocal(empty_catalog)` 清理可能残留的旧 VIEW，不再假设本地为空 |
| V213-02 | HIGH | `IsReady()` 共享字段（4 个 bool/时间戳）在同步线程写、HTTP 线程读，无原子/锁保护 | 4 个字段声明为 `std::atomic`（布尔 `atomic<bool>` + 时间戳 `atomic<int64_t>` epoch ms），`catalog_mutex_` 仅保护 `local_catalog_` |
| V213-03 | MEDIUM | 404→412 和 bootstrap reconcile 失败分支缺少阈值降级和错误日志（与主分支不一致） | 两处失败分支均加 `ARROW_LOG(ERROR)` + `consecutive_failures >= kMaxConsecutiveFailures → mark_not_ready_` |
| V213-04 | MEDIUM | `DoGetStatement` TTL 仅依赖后台清理线程，消费路径不做到期判定 | 消费路径加 `now() - created_at > kStatementCacheTTL` 检查，到期直接 erase + 返回 KeyError |
| V213-05 | MEDIUM | 预验证 `rollback_guard` 回调未做异常吞并，析构期二次异常可致进程终止 | 回调标记 `noexcept`，内部 `try/catch(...){}` 吞并回滚异常 |
| V213-06 | MEDIUM | 4.5 节 exec livenessProbe 示例与 RH-07 结论冲突 | 改为应用层 `kMaxInstanceLifetime` 自退出 + `server->Shutdown()`，移除 exec probe |
| V213-07 | MEDIUM | P3-03 与 P1-03 职责重叠（CAS 乐观锁已在 Phase 1） | P3-03 改为"DDL 冲突可视化：重试计数 metrics + 告警"，标注 CAS 基础已合并至 P1-03 |
| V213-08 | MEDIUM | 审核状态"可进入实现阶段"与 Q9 等关键前提待确认并存 | 审核状态改为"架构已收敛，需先验证 Q9 后启动 Phase 1" |
| V213-09 | LOW | 章节编号重复（两个 `1.3`） | 重新编号为 1.3→1.4→1.5 |

### 附录 O：v2.14 十五次审核修复项

| 编号 | 严重度 | 问题 | v2.14 修复 |
|------|--------|------|----------|
| V214-01 | HIGH | 412 分支 `if/else` 后缺少闭合 `}`，控制流不闭合 | 补全花括号，412 分支 `else` 正确闭合后才进入"其他错误"分支 |
| V214-02 | HIGH | DDL 预验证 `ReconcileCore` 抛异常直接逃逸，错误类型不可控 | 预验证作用域内加 `try/catch`，异常转为 `Status::Invalid` 业务错误返回 |
| V214-03 | MEDIUM | 404"其他错误"分支缺 `ARROW_LOG(ERROR)`（V213-03 修复不完整） | 该分支补充错误日志，含 `consecutive_failures` 计数 |
| V214-04 | MEDIUM | 同步线程 `catch` 路径不计入 `consecutive_failures`，与主失败策略不一致 | catch 中 `++consecutive_failures` + 阈值降级 + 日志，不再纯依赖心跳超时 |
| V214-05 | LOW | "`time_point` 支持 lock-free atomic"表述不严谨 | 改为 `std::atomic<int64_t>`（epoch ms），明确布尔 lock-free、时间戳用 int64 |

### 附录 P：v2.15 Iceberg/DuckLake 架构借鉴

> 基于 `docs/iceberg-ducklake-comparison.md` 的分析，将可直接落地到 Phase 1 的借鉴项应用到方案中。

| 编号 | 来源 | 借鉴点 | 改动位置 | 说明 |
|------|------|--------|---------|------|
| L1 | DuckLake | CAS 重试可配置 + 指数退避 | 4.1.3 DDL 伪代码、6.1 K8s YAML | 原硬编码 `retry < 3` 无退避 → 可配置 `CATALOG_MAX_RETRY`(5)、`CATALOG_RETRY_WAIT_MS`(100)、`CATALOG_RETRY_BACKOFF`(2.0)，指数退避 100→200→400→800ms |
| L2 | Iceberg | CAS 写入前归档旧版 catalog | 4.1.3 DDL 伪代码 CAS 前 | 借鉴 Iceberg 不可变历史：CAS 写入前 best-effort `PutObject` 旧 catalog 内容到 `history/catalog_v{N}.json`，失败仅 WARNING 不阻塞（v2.17 修正：写入前归档，确保内容与版本号一致） |
| — | DuckLake | P1-03 描述扩展 | 五、路线图 Phase 1 | P1-03 追加"可配置指数退避 + 旧版本归档" |

### 附录 Q：v2.16 第十六次审核修复项

| 编号 | 严重度 | 问题 | v2.16 修复 |
|------|--------|------|----------|
| V216-01 | CRITICAL | `last_sync_time_ = now()` 与声明 `last_sync_epoch_ms_`（int64 epoch ms）类型/命名不匹配，所有写入点语义不一致 | 全文统一为 `last_sync_epoch_ms_ = now_ms()`，确保赋值类型与声明一致 |
| V216-02 | HIGH | 404 分支 `continue` 跳过循环末尾 `sleep(sync_interval_)`，导致热循环 | 404 分支 `continue` 前加 `sleep(sync_interval_)` |
| V216-03 | MEDIUM | ETag 未变分支仅更新时间戳，未清零 `consecutive_failures`，偶发网络抖动后长期保持失败计数 | ETag 未变分支加 `consecutive_failures = 0`，系统正常运转时及时复位 |
| V216-04 | MEDIUM | `sync_connection`（无下划线）与 `sync_connection_`（成员变量）命名不一致 | 统一为 `sync_connection_`，线程入口处 `sync_connection_ = CreateDedicatedConnection()` |
| V216-05 | MEDIUM | 生命周期自退出仅 `server->Shutdown()` 无 `running_ = false`，且未说明进程如何退出 | 加 `running_ = false` + 注释说明 `Shutdown()→Serve()` 返回→`main()` 退出→K8s 重启 Pod |
| V216-06 | LOW | "lock-free on all major platforms" 表述仍过于绝对 | 改为推荐 `static_assert(std::atomic<T>::is_always_lock_free)` 编译期验证 |

### 附录 R：v2.17 第十七次审核修复项

| 编号 | 严重度 | 问题 | v2.17 修复 |
|------|--------|------|----------|
| V217-01 | CRITICAL | 运行中 catalog.json 404 被当作首次部署处理，自动创建空 catalog 会清空全局 VIEW | 同步线程 404 分支区分 `initial_sync_done_`：`false` → bootstrap；`true` → fail-closed + 告警，拒绝自动重建 |
| V217-02 | HIGH | 归档逻辑 CAS 成功后 `CopyObject` 复制新内容按旧版本命名，且路径与 `history/` 不一致 | 归档移至 CAS 写入前，用 `PutObject` 保存旧 catalog 原始内容到 `history/catalog_v{N}.json` |
| V217-03 | HIGH | ReconcileCore 直接遍历 VIEW 做 CREATE/DROP，未处理依赖拓扑，批量变更或冷启动可能失败 | DROP 阶段加 `CASCADE`；CREATE 阶段按 `TopologicalSort(catalog.views)` 依赖序执行；先删后建 |
| V217-04 | HIGH | ETag 未变分支清零 `consecutive_failures` 但未清 `mark_not_ready_`，恢复后实例可能永久 not-ready | ETag 未变分支加 `mark_not_ready_ = false`（HEAD 成功 = MinIO 可达 + catalog 存在） |
| V217-05 | HIGH | `sync_connection_` 在同步线程初始化但 DDL 路径直接使用，无时序保障 | DDL 路径加 `initial_sync_done_` 前置检查（ReadinessProbe 保障流量门控）+ `local_catalog_` 更新 |
| V217-06 | HIGH | 伪代码硬编码 S3 路径，与 K8s YAML `CATALOG_S3_PATH` 配置冲突 | 伪代码改用 `catalog_s3_path_` 成员变量，由 `CATALOG_S3_PATH` 初始化 |
| V217-07 | MEDIUM | `ReadCatalogFromMinIO()` 多处结构化绑定未解包 `Result`，错误路径不清晰 | DDL 路径用 `ARROW_ASSIGN_OR_RAISE`，同步线程用显式 `ok()` 检查 + 失败处理 |
| V217-08 | MEDIUM | 指数退避 `pow` + `int` 无上限，流程图残留"最多3次"旧语义 | 退避加 `std::min(..., 5000)` 上限；流程图统一为"可配置，默认最多 5 次" |
| V217-09 | MEDIUM | `running_` 在同步线程读、生命周期写，未声明为 atomic | 新增 `std::atomic<bool> running_{true}` 到字段声明，`while` 改用 `.load()` |
| V217-10 | MEDIUM | 就绪心跳阈值固定 60s，与可配置 `CATALOG_SYNC_INTERVAL_SEC` 未联动 | 改为 `sync_interval_ms_ * kHeartbeatMultiplier`（默认 ×6），随配置自适应 |
| V217-11 | MEDIUM | RH-06"自定义 HPA 指标已纳入"但 YAML 中 custom metrics 仍注释 | P3-02 描述改为"Phase 3 追加自定义 metrics"，YAML 注释标注"Phase 3" |
| V217-12 | MEDIUM | Ingress 示例缺少会话亲和配置，与正文说明冲突 | 补充 `upstream-hash-by` 和 cookie 亲和注释示例 |
| V217-13 | MEDIUM | Q9 失败时 fallback 仅有概念描述，缺少路线图任务 | 新增 P1-11"Q9 验证 + fallback leader election" |
| V217-14 | LOW | 章节编号重复（两个 `4.4`） | 重新编号 4.4→4.5→4.6→4.7（含子节） |
| V217-15 | LOW | 附录 N V213-02 仍写 `time_point`，与正文 `int64 epoch ms` 不一致 | 更新为 `atomic<bool>` + `atomic<int64_t>` epoch ms |

> **开放确认项回复**：
> 1. `local_catalog_` 已在 DDL 成功路径同步更新（`local_catalog_ = new_catalog`），确保 SQL 审计/鉴权可即时使用最新 catalog。
> 2. 运行中 404 已改为 fail-closed（V217-01），不自动重建空 catalog。运维需手动恢复 `catalog.json` 后实例自动恢复。

### 附录 S：v2.18 第十八次审核修复项（全量复审）

| 编号 | 严重度 | 问题 | v2.18 修复 |
|------|--------|------|----------|
| V218-01 | CRITICAL | DDL 在 CAS 成功后才做 `initial_sync_done_` 检查，导致"已提交但返回失败"语义矛盾 | `initial_sync_done_` 检查提前到 CAS 重试循环之前（函数入口处），场景 B 改为 DDL 不参与 bootstrap |
| V218-02 | HIGH | 同步线程 GET catalog 失败分支 `continue` 跳过尾部 `sleep`，MinIO 抖动时热循环 | GET 失败分支 `continue` 前加 `sleep(sync_interval_)` |
| V218-03 | HIGH | `HeadS3Object` 非 404 错误（网络/权限）直接 `*head_result` 解引用，行为未定义 | 404 分支后新增 `!head_result.ok()` 检查 → 计入失败 + sleep + continue |
| V218-04 | HIGH | `QueryLocalViews` 返回所有 VIEW 含系统/临时视图，DROP CASCADE 误删非受管对象 | 改为 `QueryManagedViews`：按 `schema_name='main' AND NOT internal` 过滤，仅管理 catalog 受管 VIEW |
| V218-05 | MEDIUM | 归档路径 `"history/..."` 未绑定 `catalog_s3_path_`，与同步路径不在同一 bucket/prefix | 改为 `catalog_s3_path_ + "/history/catalog_v{N}.json"` |
| V218-06 | MEDIUM | 伪代码变量 `update.query` 和 `command.transaction_id` 混用，实现时易出错 | 统一为 `update`（`StatementUpdate`），函数签名补全参数类型 |
| V218-07 | MEDIUM | 心跳阈值已改为动态公式，但 RC-06 表、YAML 注释、附录仍写固定"60s" | 全文更新为 `sync_interval × 6`，与 `IsReady()` 代码一致 |
| V218-08 | LOW | 章节交叉引用错误：`见 4.1.7` 应为 4.1.6，`详见 4.6 节` 应为 4.7 | 更正两处引用 |
| V218-09 | LOW | `sync_interval_ms_` 和 `kHeartbeatMultiplier` 在 `IsReady()` 中使用但字段声明未包含 | 字段声明新增两项：`int64_t sync_interval_ms_` + `static constexpr int kHeartbeatMultiplier = 6` |
