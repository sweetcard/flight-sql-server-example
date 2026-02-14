# Flight SQL Server 生产级升级方案 v2：无状态计算架构

**创建日期：** 2026-02-14
**基于分支：** `duckdb_v1.4.4_gizmosql_arrow23`
**前置文档：** `docs/production-upgrade-plan.md`（通用分析，保留作为参考）
**目标场景：** Parquet on MinIO + DuckDB 无状态计算 + Flight SQL 协议接入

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

### 1.3 架构本质

```
传统架构：  Client → Flight SQL → DuckDB → 本地 .duckdb 文件（有状态，文件锁）
新架构：    Client → Flight SQL → DuckDB → MinIO/S3（无状态，无文件锁）
```

DuckDB 从"有状态数据库"变为"无状态 Parquet 查询引擎"。这一转变消除了原方案中最困难的两个问题：水平扩展和读写分离。

### 1.4 典型 VIEW 定义示例

```sql
-- MinIO 连接配置（通过 INIT_SQL_COMMANDS 注入）
SET s3_endpoint = 'minio.internal:9000';
SET s3_access_key_id = '${MINIO_ACCESS_KEY}';
SET s3_secret_access_key = '${MINIO_SECRET_KEY}';
SET s3_use_ssl = false;
SET s3_url_style = 'path';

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
┌──────────┐  ┌──────────┐  ┌──────────┐
│ Flight   │  │ Flight   │  │ Flight   │
│ SQL #1   │  │ SQL #2   │  │ SQL #N   │
│          │  │          │  │          │
│ DuckDB   │  │ DuckDB   │  │ DuckDB   │
│ (memory) │  │ (memory) │  │ (memory) │
└────┬─────┘  └────┬─────┘  └────┬─────┘
     │              │              │
     │  ┌───── DDL 自同步 ─────┐  │
     │  │ 执行 DDL 的实例：     │  │
     │  │   导出 VIEWs → MinIO │  │
     │  │ 其他实例：            │  │
     │  │   轮询 version →     │  │
     │  │   检测变更 → 增量应用 │  │
     │  └──────────────────────┘  │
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
  │       ├── version                 │     版本号（快速变更检测）
  │       ├── views.sql               │     全量 VIEW 定义
  │       └── history/                │     历史版本（可选）
  └──────────────────────────────────┘

  ┌────────────────────────────────────────────────┐
  │  Monitoring Stack                               │
  │  Prometheus → Grafana → AlertManager            │
  └────────────────────────────────────────────────┘
```

**DDL 流转路径**：DI → LB → Flight SQL 某实例（执行 + 持久化到 MinIO）→ 其他实例（轮询 MinIO 自动同步）

**查询流转路径**：Client → LB → Flight SQL 任意实例 → DuckDB VIEW → MinIO Parquet

### 3.2 关键设计决策

| 决策 | 选择 | 理由 |
|------|------|------|
| DuckDB 运行模式 | 纯内存（`:memory:`） | 无需本地文件，实例无状态 |
| 数据访问方式 | `read_parquet('s3://...')` 的 VIEW | 解耦存储与计算 |
| 实例间状态 | 仅 catalog 共享（MinIO） | 数据无状态，catalog 通过 MinIO 自同步 |
| VIEW 定义来源 | Flight SQL 自管理 | DDL 经 Flight SQL 执行后自动持久化到 MinIO |
| 写入路径 | DI → MinIO（Parquet）+ DI → Flight SQL（DDL） | 数据和元数据分离 |
| 扩缩策略 | K8s HPA（基于 CPU / 请求数） | 无状态，秒级扩缩 |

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

#### 4.1.3 方案 E 详细设计：DDL 拦截 + MinIO 持久化 + 版本号同步

**整体流程**：

```
DI ──JDBC CREATE VIEW──→ [Flight SQL #1]（LB 选中）
                               │
                               ├── 1. 本地 DuckDB 执行 CREATE VIEW ✓
                               │
                               ├── 2. 导出全量 VIEW 定义 → MinIO
                               │      s3://warehouse/_catalog/views.sql（覆盖写）
                               │      s3://warehouse/_catalog/version（版本号 +1）
                               │
                               └── 本实例已生效 ✓

            [Flight SQL #2]  [Flight SQL #3]  ...  [Flight SQL #N]
                   │              │                     │
                   └──── 后台线程每 5-10s 检查 version ───┘
                         版本号变了 → 拉取 views.sql → diff → 增量应用
                         版本号没变 → 跳过（读一个整数，开销为零）
```

**DDL 拦截点**（`DoPutCommandStatementUpdate` 中）：

```cpp
// 伪代码
arrow::Result<int64_t> DoPutCommandStatementUpdate(...) {
    auto sql = update.query;

    // 正常执行 DDL/DML
    auto result = ExecuteSql(connection, sql);

    // 如果是 VIEW 相关 DDL，触发 catalog 持久化
    if (IsViewDDL(sql)) {      // CREATE VIEW / DROP VIEW / ALTER VIEW
        PersistCatalogToMinIO();
    }

    return result;
}
```

**VIEW 状态导出**（利用 DuckDB 自身能力）：

```sql
-- DuckDB 可以查出所有 VIEW 定义
SELECT view_name, sql FROM duckdb_views() WHERE schema_name = 'main';
```

导出为幂等 SQL 文件写入 MinIO：

```sql
-- catalog version: 47
-- generated: 2026-02-14T10:30:00Z
-- source_instance: flight-sql-7b8f9-xk2pz

DROP VIEW IF EXISTS orders;
CREATE VIEW orders AS SELECT * FROM read_parquet('s3://warehouse/orders/**/*.parquet', hive_partitioning=true);

DROP VIEW IF EXISTS customers;
CREATE VIEW customers AS SELECT * FROM read_parquet('s3://warehouse/customers/*.parquet');
```

**其他实例同步线程**：

```cpp
// 后台线程，每 5-10s 执行
void CatalogSyncThread() {
    while (running_) {
        auto remote_version = ReadS3Object("s3://warehouse/_catalog/version");
        if (remote_version != local_version_) {
            auto views_sql = ReadS3Object("s3://warehouse/_catalog/views.sql");
            ApplyDelta(views_sql);  // diff 当前 VIEW 与远端，增量应用
            local_version_ = remote_version;
            ARROW_LOG(INFO) << "Catalog synced to version " << remote_version;
        }
        sleep(sync_interval_);  // 5-10s
    }
}
```

**新实例冷启动**：同步线程第一次运行时 `local_version_=0 != remote_version`，自动拉取全量 catalog 并应用。不需要任何额外的 initContainer 或启动脚本。

#### 4.1.4 并发 DDL 安全性

两个 DI 请求同时发 CREATE VIEW 到不同实例的场景：

```
T=0  DI 请求 A → Instance #1: CREATE VIEW foo ...
T=0  DI 请求 B → Instance #2: CREATE VIEW bar ...

#1 执行 foo → 导出 {foo} → 写 MinIO version=1
#2 执行 bar → 导出 {bar} → 写 MinIO version=1  ← 覆盖了 #1 的！
```

**解决方案：乐观并发控制**

```
1. 读取当前 version = N
2. 本地执行 DDL
3. 写入 MinIO 时携带条件：仅当 version 仍为 N 时写入
   - 成功 → version = N+1
   - 冲突 → 重新读取远端最新 catalog，merge 本地变更，重试
```

实际上 DDL 频率很低（一天几次到几十次），冲突概率接近于零。

#### 4.1.5 Catalog MinIO 存储结构

```
s3://warehouse/_catalog/
├── version                # 纯数字文件（如 "47"），用于快速变更检测
├── views.sql              # 当前全量 VIEW 定义（幂等 SQL）
├── init_settings.sql      # DuckDB 全局设置（memory_limit, threads 等）
└── history/               # 历史版本（可选，用于回滚和审计）
    ├── views_v45.sql
    ├── views_v46.sql
    └── views_v47.sql
```

#### 4.1.6 与 MySQL 备份的关系

DI 仍然将 VIEW 定义保存到 MySQL，这作为**独立备份**保留：
- MySQL 中的定义是 DI 的业务记录，供 DI 自身管理使用
- MinIO 上的 `views.sql` 是 Flight SQL 集群的运行时 catalog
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

然后在 `INIT_SQL_COMMANDS` 中引用：
```sql
SET s3_access_key_id = '${MINIO_ACCESS_KEY}';
SET s3_secret_access_key = '${MINIO_SECRET_KEY}';
```

> **注意**：当前 `flight_sql_library.cpp` 的 `INIT_SQL_COMMANDS` 处理需要增强，支持环境变量替换。

---

### 4.3 DuckDB 性能调优（MinIO 场景）

#### 关键参数

```sql
-- 内存限制（防止单实例 OOM，根据 Pod 资源限制设定）
SET memory_limit = '2GB';

-- 线程数（与 Pod CPU 限制对齐）
SET threads = 4;

-- S3/MinIO 连接参数
SET s3_endpoint = 'minio.internal:9000';
SET s3_use_ssl = false;
SET s3_url_style = 'path';
SET s3_region = 'us-east-1';

-- httpfs 并行度（提升远程 Parquet 扫描吞吐）
SET httpfs_threads = 8;

-- 扩展自动加载
SET autoinstall_known_extensions = true;
SET autoload_known_extensions = true;
```

#### Parquet 文件组织建议

| 策略 | 效果 | 说明 |
|------|------|------|
| **Hive 分区** | 裁剪不需要的分区目录 | 按日期/区域等高选择性列分区 |
| **行组大小** | 控制在 64-128MB | 过小导致元数据开销，过大导致内存压力 |
| **列排序** | 提升 min/max 过滤效果 | 按常用过滤列排序后写入 |
| **文件数量** | 每个分区 1-10 个文件 | 过多小文件导致元数据开销 |
| **压缩** | Snappy（速度优先）或 ZSTD（压缩率优先） | OLAP 场景推荐 ZSTD |

---

### 4.4 查询结果缓存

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

### 4.5 实例生命周期管理

无状态实例可以利用**定期轮替**简化资源泄漏问题：

```yaml
# K8s Deployment 配置
spec:
  template:
    spec:
      containers:
        - name: flight-sql
          # 实例最大存活时间（4 小时后优雅退出）
          # 通过自定义逻辑或 K8s CronJob + 滚动重启实现
          livenessProbe:
            exec:
              command: ["check-uptime", "--max-hours=4"]
            periodSeconds: 60
```

效果：
- PS 泄漏、事务泄漏、内存碎片，都被实例重启自然清理
- 不替代应用层清理逻辑，但提供安全兜底
- 配合 K8s `maxSurge` / `maxUnavailable` 实现无感轮替

---

### 4.6 gRPC 负载均衡

#### 4.6.1 为什么 L4 就够用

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

#### 4.6.2 完整验证链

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

#### 4.6.3 各场景行为验证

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

#### 4.6.4 方案对比与选择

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

#### 4.6.5 边界条件

| 场景 | 影响 | 是否需要关注 |
|------|------|------------|
| 客户端极少（< 10 个）但查询量大 | 可能某些实例过载 | 当前场景（数万客户端）不适用 |
| gRPC 客户端配置了 `round_robin` LB 策略 | 同一 Channel 的请求可能分散到不同 Pod | 标准 JDBC/ADBC 驱动使用默认 `pick_first`，不会出现 |
| 长时间空闲后连接被回收再重连 | 可能打到不同实例，丢失 PS | 正常行为，客户端需重建 PS |
| 扩容新增 Pod | 已有连接不会迁移到新 Pod | 新连接会被分配到新 Pod，随时间自然均衡 |

---

## 五、修订后的升级路线图

### Phase 1：可运行的多实例架构（2 周）

**目标：多实例部署，基础查询能力，VIEW catalog 管理**

| 编号 | 任务 | 涉及文件 | 优先级 |
|------|------|---------|--------|
| P1-01 | DuckDB 内存模式支持（`:memory:` + 无本地文件） | `duckdb_server.cpp`, `flight_sql_library.cpp` | **CRITICAL** |
| P1-02 | MinIO/S3 连接配置通过 INIT_SQL 注入 | `flight_sql_library.cpp`, 启动脚本 | **CRITICAL** |
| P1-03 | DDL 拦截 + MinIO catalog 持久化（VIEW DDL 执行后自动导出到 MinIO） | `duckdb_server.cpp`, 新增 `catalog_sync.cpp` | **CRITICAL** |
| P1-04 | Catalog 同步线程（启动冷加载 + 运行时版本号轮询 + 增量应用） | 新增 `catalog_sync.cpp` | **CRITICAL** |
| P1-05 | INIT_SQL 支持环境变量替换（`${VAR}` 语法） | `flight_sql_library.cpp` | **HIGH** |
| P1-06 | K8s Deployment + Service YAML（无状态多副本） | 新增 `k8s/` | **HIGH** |
| P1-07 | 健康检查改进（不暴露密码） | Dockerfile, K8s probes | **HIGH** |
| P1-08 | DuckDB 资源限制参数化（memory_limit, threads） | `flight_sql_library.cpp` | **MEDIUM** |

### Phase 2：可靠 + 可观测（2-3 周）

**目标：生产可运维，查询缓存，安全加固**

| 编号 | 任务 | 涉及文件 | 优先级 |
|------|------|---------|--------|
| P2-01 | Prometheus metrics endpoint | 新增 `metrics.cpp`, `flight_sql_library.cpp` | **CRITICAL** |
| P2-02 | 核心指标：请求计数/延迟/错误率/PS 数量/MinIO 延迟 | 各 server 文件 | **CRITICAL** |
| P2-03 | 结构化 JSON 日志 + 请求 correlation ID | `flight_sql_library.cpp`, 所有 server 文件 | **HIGH** |
| P2-04 | 查询结果缓存 L1（实例内 LRU） | `duckdb_server.cpp` | **HIGH** |
| P2-05 | 认证限流（令牌桶，5 次失败锁 5 分钟） | `flight_sql_security.cpp` | **HIGH** |
| P2-06 | 常量时间密码比较 | `flight_sql_security.cpp` | **HIGH** |
| P2-07 | PS TTL（30min）+ 最大数量（10000）+ 后台清理 | `duckdb_server.cpp` | **HIGH** |
| P2-08 | 事务 idle timeout（5min 自动 ROLLBACK） | `duckdb_server.cpp` | **MEDIUM** |
| P2-09 | 超时监控线程池化（单线程 + priority_queue） | `duckdb_server.cpp` | **MEDIUM** |
| P2-10 | CI 集成测试 + 镜像漏洞扫描 | `.github/workflows/` | **HIGH** |

### Phase 3：弹性 + 热更新（2-3 周）

**目标：自动扩缩，VIEW 热更新，完善运维工具**

| 编号 | 任务 | 涉及文件 | 优先级 |
|------|------|---------|--------|
| P3-01 | Helm Chart（参数化多环境部署） | 新增 `helm/` | **HIGH** |
| P3-02 | HPA 自动扩缩（基于 CPU / 请求数） | `k8s/hpa.yaml` | **HIGH** |
| P3-03 | Catalog 并发 DDL 乐观锁（多实例同时执行 DDL 的冲突解决） | `catalog_sync.cpp` | **MEDIUM** |
| P3-04 | 实例定期轮替（maxLifetime + 优雅退出） | K8s 配置 + 应用逻辑 | **MEDIUM** |
| P3-05 | 连接池（实例内 DuckDB Connection Pool） | `duckdb_server.cpp` | **MEDIUM** |
| P3-06 | 锁优化（shared_mutex） | `duckdb_server.cpp` | **MEDIUM** |
| P3-07 | Grafana Dashboard JSON | 新增 `monitoring/` | **MEDIUM** |
| P3-08 | AlertManager 告警规则 | 新增 `monitoring/` | **MEDIUM** |
| P3-09 | 运维 Runbook（部署/监控/故障排查） | 新增 `docs/operations/` | **MEDIUM** |

### Phase 4：精细化治理（按需）

**目标：多租户、权限、高级优化**

| 编号 | 任务 | 描述 | 优先级 |
|------|------|------|--------|
| P4-01 | RBAC 权限体系 | 基于角色的 VIEW 级读权限控制 | **HIGH** |
| P4-02 | 查询队列 + 优先级 | 资源组隔离，防止大查询饿死小查询 | **HIGH** |
| P4-03 | 审计日志 | 记录所有认证、查询操作 | **MEDIUM** |
| P4-04 | 查询缓存 L2（Redis 跨实例共享） | 提升缓存命中率 | **MEDIUM** |
| P4-05 | Per-user 并发 / QPS 限制 | 防止单用户耗尽资源 | **MEDIUM** |
| P4-06 | JWT 密钥轮转 | 多密钥支持 + 自动轮转 | **LOW** |
| P4-07 | OpenTelemetry 分布式追踪 | 查询链路端到端追踪 | **LOW** |
| P4-08 | MinIO Event 驱动缓存失效 | 替代定期轮询，实时感知数据变更 | **LOW** |

---

## 六、Kubernetes 部署参考架构

### 6.1 Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: flight-sql-server
  labels:
    app: flight-sql-server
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
      containers:
        - name: flight-sql
          image: voltrondata/flight-sql:latest-slim
          ports:
            - containerPort: 31337
              name: grpc
            - containerPort: 9090
              name: metrics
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
            - name: READONLY
              value: "0"
            - name: QUERY_TIMEOUT
              value: "300"
            - name: LOG_LEVEL
              value: "info"
            - name: INIT_SQL_COMMANDS
              value: >-
                SET s3_endpoint='minio.storage:9000';
                SET s3_access_key_id='${MINIO_ACCESS_KEY}';
                SET s3_secret_access_key='${MINIO_SECRET_KEY}';
                SET s3_use_ssl=false;
                SET s3_url_style='path';
                SET memory_limit='2GB';
                SET threads=4;
            # Catalog 同步配置
            - name: CATALOG_S3_PATH
              value: "s3://warehouse/_catalog"
            - name: CATALOG_SYNC_INTERVAL_SEC
              value: "10"
          volumeMounts:
            - name: tls-certs
              mountPath: /tls
              readOnly: true
          livenessProbe:
            exec:
              command:
                - flight_sql_client
                - --host=localhost
                - --port=31337
                - --query=SELECT 1
                - --use-tls
                - --tls-skip-verify
            initialDelaySeconds: 10
            periodSeconds: 30
          readinessProbe:
            exec:
              command:
                - flight_sql_client
                - --host=localhost
                - --port=31337
                - --query=SELECT 1
                - --use-tls
                - --tls-skip-verify
            initialDelaySeconds: 5
            periodSeconds: 10
      # 无需 initContainer：catalog 由 Flight SQL 内置同步线程在启动时自动从 MinIO 加载
      volumes:
        - name: tls-certs
          secret:
            secretName: flight-sql-tls
---
# L4 ClusterIP Service —— gRPC + HTTP/2 天然提供连接级会话亲和
# 无需 Envoy/Istio 等 L7 代理（详见 4.6 节分析）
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
```

---

## 七、性能模型估算

### 7.1 单实例容量（4 CPU / 4GB 内存）

| 查询类型 | 预估 QPS | 瓶颈 |
|----------|---------|------|
| 简单聚合（单 Parquet 文件，< 100MB） | 50-100 | CPU |
| 中等查询（多文件 JOIN，100MB-1GB 扫描） | 10-30 | MinIO 网络 + CPU |
| 大扫描（> 1GB 数据扫描） | 2-5 | MinIO 网络带宽 |
| 元数据查询（GetTables, GetSchemas） | 200+ | 极轻量 |

### 7.2 多实例线性扩展

| 实例数 | 预估总 QPS（中等查询） | 预估并发用户 |
|--------|----------------------|-------------|
| 3 | 30-90 | 300-900 |
| 10 | 100-300 | 1,000-3,000 |
| 20 | 200-600 | 2,000-6,000 |
| 50 | 500-1,500 | 5,000-15,000 |

> 前提：MinIO 集群吞吐不成为瓶颈（MinIO 本身可横向扩展）。

### 7.3 查询缓存加速

假设 30% 查询命中缓存（热点查询重复率），有效 QPS 提升 ~1.4x。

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
| **新增关注点** | — | DDL 集群传播、MinIO 调优 | 新架构引入的问题 |
| **移除的关注点** | 读写分离、rsync、文件锁 | — | 不再存在 |

---

## 九、待深入讨论的开放问题

| 编号 | 问题 | 影响决策 | 状态 |
|------|------|---------|------|
| Q1 | ~~VIEW 变更频率如何？~~ | ~~决定 catalog 同步方案~~ | **已解决**：DDL 自管理方案与频率无关，实时拦截 + 秒级同步 |
| Q2 | DI 除了 CREATE VIEW 外，是否还通过 Flight SQL 执行其他 DDL/DML（如 INSERT）？ | 决定 DDL 拦截范围：仅 VIEW DDL 还是所有写操作 |
| Q3 | MinIO 与 Flight SQL 是否在同一内网？网络延迟预期？ | 影响查询缓存策略和 Parquet 文件组织建议 |
| Q4 | 数据规模：总数据量 / 单表最大 / Parquet 文件数量？ | 影响 DuckDB 内存配置和实例规格 |
| Q5 | 客户端类型：JDBC/ODBC 工具 vs 自研应用？ | 影响 SQL 兼容性需求和 Prepared Statement 使用模式 |
| Q6 | 多租户需求：是否需要不同用户看到不同 VIEW？ | 影响 RBAC 设计和是否需要 per-tenant catalog |
| Q7 | MinIO 是否已有事件通知（S3 Event Notification）？ | 影响缓存失效策略（事件驱动 vs 定期轮询） |
| Q8 | DI 创建 VIEW 后是否期望立即可查询（强一致），还是可接受秒级延迟（最终一致）？ | 影响同步间隔配置和是否需要同步写（等待所有实例确认） |

---

## 十、下一步行动

1. **对齐开放问题 Q1-Q7**（确定场景细节）
2. **Phase 1 详细设计**（代码级方案，逐任务拆解）
3. **原型验证**（DuckDB `:memory:` + MinIO VIEW 的基本通路）
4. **性能基线测试**（单实例 TPC-H on MinIO Parquet）
