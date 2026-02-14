# Flight SQL Server 生产级 OLAP 产品分析与升级规划

**分析日期：** 2026-02-14
**分析分支：** `duckdb_v1.4.4_gizmosql_arrow23`
**分析范围：** 全部 C++ 源码、Dockerfile（4 个）、CI/CD、脚本、部署配置、测试套件
**目标场景：** 面向数万并发的生产级 OLAP 查询服务

---

## 一、项目定位与现状评估

### 1.1 项目核心价值

本项目提供了一个基于 Apache Arrow Flight SQL 协议的查询服务，以 DuckDB v1.4.4 为嵌入式 OLAP 引擎。其核心价值在于：

- 完整实现 Flight SQL 协议（GetFlightInfo、DoGet、DoPut、Prepared Statement、Transaction 等）
- DuckDB 原生 Arrow 数据通道，零拷贝高效传输
- JWT 认证 + TLS/mTLS 安全基础
- 只读模式、查询超时（Interrupt API）、结构化启动日志等企业特性
- 经过代码审查修复 21/36 项问题，核心路径正确性已验证

### 1.2 当前能力 vs 目标场景差距

| 维度 | 当前水平 | 数万并发 OLAP 要求 | 差距等级 |
|------|----------|-------------------|---------|
| 并发用户 | ~100-500 | 10,000+ | **架构级** |
| 连接管理 | 无连接池，每请求新建 | 连接池 + 复用 + 限流 | **缺失** |
| 资源回收 | 无 TTL / LRU / 上限 | 自动清理 + 上限 + 监控 | **缺失** |
| 可观测性 | 纯文本日志 | Prometheus + Tracing + 结构化日志 | **缺失** |
| 水平扩展 | 单实例（嵌入式 DuckDB） | 多副本 + 负载均衡 | **架构级缺失** |
| 高可用 | 单进程 | 故障转移 + 多副本 | **缺失** |
| 安全加固 | JWT + TLS 基础 | 限流 + 审计 + 密钥轮转 | **部分缺失** |
| 部署运维 | Docker 镜像 + 手动 | K8s + Helm + CI/CD + 运维手册 | **不完整** |

### 1.3 总体判断

当前处于 **"功能完整的参考实现"** 到 **"生产级服务"** 之间。代码质量高，协议实现正确，但并发模型、资源管理、可观测性三大支柱均不满足万级并发需求。

---

## 二、六大核心短板详细分析

### 2.1 并发模型——最大的结构性瓶颈

#### 问题描述

每个请求都创建新的 DuckDB Connection，没有连接池。

**关键代码** `src/duckdb/duckdb_server.cpp:558-562`：
```cpp
[[nodiscard]] std::shared_ptr<duckdb::Connection> CreateConnection() const {
    ARROW_LOG(INFO) << "Creating new connection";
    auto db_conn = std::make_shared<duckdb::Connection>(*db_instance_);
    return db_conn;
}
```

此函数在以下所有操作中被调用：
- `DoGetCatalogs()` — 每次目录查询
- `DoGetDbSchemas()` — 每次 schema 查询
- `DoGetTables()` — 每次表列表查询
- `DoGetPreparedStatement()` — 每次 PS 执行
- `DoPutCommandStatementUpdate()` — 每次写操作
- `DoGetImportedKeys()` / `DoGetExportedKeys()` / `DoGetPrimaryKeys()` 等

#### gRPC 线程池未配置

`src/library/flight_sql_library.cpp:128`：
```cpp
arrow::flight::FlightServerOptions options(location);
// 未设置 thread_pool_size / max_concurrent_streams / keepalive
```

gRPC C++ 默认线程池为 `min(4, num_cores)`，远不足以处理高并发。

#### 锁竞争

`src/duckdb/duckdb_server.cpp` 中两个全局互斥锁：
```cpp
std::mutex prepared_statements_mutex_;   // 所有 PS 操作串行化
std::mutex transactions_mutex_;          // 所有事务操作串行化
```

`prepared_statements_mutex_` 是热锁：CreatePS / ClosePS / GetPS / PutPS 全部经过它。高并发下成为瓶颈。

#### 影响

| 并发用户数 | 预期表现 |
|-----------|---------|
| 1-50 | 正常，延迟可接受 |
| 50-500 | 连接创建开销显著，锁竞争开始出现 |
| 500-1000 | 性能退化，gRPC 线程饱和 |
| 1000+ | 内存激增，连接创建失败，服务不可用 |

#### 改进方向

1. 引入 DuckDB Connection Pool（bounded，max_size=100-200，idle_timeout=60s）
2. 显式配置 gRPC 线程池（`grpc.max_concurrent_streams`、`grpc.thread_pool_size`）
3. 请求排队 + 背压机制（连接池耗尽时返回 `RESOURCE_EXHAUSTED`）
4. 锁优化：`std::mutex` → `std::shared_mutex`（读多写少），或分段锁（sharded map）

---

### 2.2 资源泄漏——三个定时炸弹

#### 2.2.1 Prepared Statement 无清理

**位置** `src/duckdb/duckdb_server.cpp:595-606`

Prepared Statement 存入 `prepared_statements_` map 后，除非客户端显式调用 `ClosePreparedStatement`，否则永不清理：
- 无 TTL（生存时间）
- 无 LRU 淘汰
- 无最大数量限制
- 无后台清理线程

**风险**：客户端异常断连后 PS 永久泄漏 → 内存持续增长 → OOM

#### 2.2.2 事务连接无超时

**位置** `src/duckdb/duckdb_server.cpp:895-904`

`BeginTransaction` 创建的连接存入 `open_transactions_` map，如果客户端不调用 `EndTransaction`：
- 连接永久占用
- DuckDB 目录锁可能被持有
- 无 idle timeout 自动回收

#### 2.2.3 超时线程无限累积

**位置** `src/duckdb/duckdb_server.cpp:514-527`

每个带超时的查询都 `std::thread().detach()` 一个监控线程：
```cpp
std::thread([conn_ptr, timeout_seconds, done_flag]() {
    // 每 100ms 轮询一次直到超时或完成
    while (...) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
}).detach();
```

1 万并发查询 = 1 万个 detached 线程（每个 ~8KB 栈），导致线程爆炸。

#### 改进方向

| 资源 | 解决方案 |
|------|---------|
| Prepared Statement | 添加 TTL（30min）+ 最大数量（10000）+ 后台清理线程（60s 扫描） |
| 事务连接 | 添加 idle timeout（5min 无操作自动 ROLLBACK） |
| 超时监控 | 改为单一 timer 线程 + `std::priority_queue`（或 Boost.Asio deadline_timer） |

---

### 2.3 可观测性——生产环境的盲区

#### 当前状态

仅有 `ARROW_LOG(INFO/WARNING/ERROR)` 纯文本日志输出到 stdout。

#### 缺失矩阵

| 类型 | 缺失项 | 生产影响 |
|------|--------|---------|
| **Metrics** | 无 Prometheus endpoint | 无法监控 QPS、延迟、错误率 |
| | 无连接池指标 | 无法发现连接泄漏 |
| | 无 PS 数量指标 | 无法发现内存泄漏趋势 |
| | 无 DuckDB 内存指标 | 无法做容量规划 |
| **Tracing** | 无 OpenTelemetry | 无法追踪慢查询链路 |
| | 无请求关联 ID | 无法关联日志和请求 |
| **Logging** | 非结构化（纯文本） | 日志分析困难 |
| | 无 JSON 格式 | 无法对接 ELK/Loki |
| | 无审计日志 | 合规审计无法满足 |
| **Alerting** | 无资源饱和预警 | 问题发现滞后 |
| | 无错误率报警 | 故障响应慢 |

#### 关键指标设计（Prometheus）

应暴露的核心指标：

```
# 请求指标
flight_sql_requests_total{method, status}           counter
flight_sql_request_duration_seconds{method}          histogram
flight_sql_request_in_flight{method}                 gauge

# 连接指标
flight_sql_connections_active                        gauge
flight_sql_connections_created_total                  counter
flight_sql_connection_pool_size                       gauge
flight_sql_connection_pool_available                  gauge

# Prepared Statement 指标
flight_sql_prepared_statements_active                 gauge
flight_sql_prepared_statements_created_total           counter
flight_sql_prepared_statements_expired_total            counter

# 事务指标
flight_sql_transactions_active                        gauge
flight_sql_transactions_timeout_total                  counter

# DuckDB 引擎指标
flight_sql_duckdb_memory_bytes                        gauge
flight_sql_duckdb_query_duration_seconds              histogram

# 认证指标
flight_sql_auth_attempts_total{result}               counter
flight_sql_auth_failures_total                        counter
```

---

### 2.4 水平扩展能力为零

#### 根本原因

DuckDB 是嵌入式数据库，`db_instance_` 是进程内共享单例：

```
当前架构（单点）：
[Client] → [gRPC] → [单一 DuckDBFlightSqlServer] → [DuckDB 嵌入式引擎]
                                                      └── 文件锁（单写者）
```

- 无法多实例部署（DuckDB 数据库文件锁互斥）
- 无法读写分离（DuckDB MVCC 支持读并发，但写入串行化）
- 无法分片（DuckDB 无原生分布式能力）

#### 三条演进路径

**方案 A：读写分离网关（适用 1000-5000 并发）**

```
                    [gRPC Load Balancer]
                    ├── 写入路由 ──→ [Flight SQL Writer] → [DuckDB Primary]
                    │                                        ↓ (定期 rsync/cp)
                    └── 读取路由 ──→ [Flight SQL Reader ×N] → [DuckDB Readonly 副本 ×N]
                                     (READONLY=1, HPA 自动扩缩)
```

- 改造量：中等（需加路由层 + 数据同步机制）
- DuckDB `READONLY=1` 模式支持多进程同时读取
- 写入仍是单点，但 OLAP 场景以读为主，可接受

**方案 B：协议网关 + 外部 OLAP（适用 5000-50000 并发）**

```
[Flight SQL 协议网关（无状态）]
     ↓
[ClickHouse / StarRocks / Druid 集群]
     ↓
[分布式存储 (S3 / HDFS / Iceberg)]
```

- Flight SQL 层仅做协议转换 + 认证 + 限流
- 查询执行完全交给原生分布式引擎
- 改造量：大（需重写 backend）

**方案 C：Serverless（无上限）**

```
[Flight SQL 薄网关]
     ↓
[AWS Athena / Google BigQuery / Databricks SQL]
```

- 按查询付费，无需管理计算资源
- 改造量：大（需对接 SDK）

#### 推荐

- 近期（3 个月内）：采用 **方案 A**，投入产出比最高
- 中期（6-12 个月）：根据业务规模决定是否演进到 **方案 B**

---

### 2.5 安全加固不足

#### 已有基础

| 已实现 | 位置 |
|--------|------|
| JWT Bearer Token 认证 | `src/library/flight_sql_security.cpp` |
| Token 过期（1 小时） | `flight_sql_security.cpp:13` |
| TLS 加密传输 | `flight_sql_library.cpp:130-135` |
| mTLS 双向认证 | `flight_sql_library.cpp:147-152` |
| 错误信息脱敏 | `duckdb_statement.cpp:121-142`（H08 已修复） |

#### 缺失的公网级防护

| 缺失项 | 风险 | 严重度 | 改进方案 |
|--------|------|--------|---------|
| 认证限流 | 暴力破解密码 | **CRITICAL** | 令牌桶算法，5 次失败锁定 5 分钟 |
| 常量时间密码比较 | 时序攻击泄露密码 | **HIGH** | 使用 `crypto_memcmp` 或 HMAC 比较 |
| Per-user 查询限制 | 单用户耗尽服务器资源 | **HIGH** | 每用户 QPS 限制 + 并发查询上限 |
| TLS 版本约束 | 降级攻击（TLS 1.0/1.1） | **MEDIUM** | 强制 TLS 1.2+，限定密码套件 |
| JWT 密钥轮转 | SECRET_KEY 泄漏后无法更换 | **MEDIUM** | 支持多密钥 + 定期轮转 |
| 审计日志 | 合规审计（SOC2/等保）不通过 | **HIGH** | 记录所有认证、DDL、DML 操作 |
| IP 白名单 / ACL | 未授权访问 | **MEDIUM** | gRPC interceptor 层过滤 |
| RBAC 权限 | 所有用户权限相同 | **MEDIUM** | 基于角色的读/写/管理权限 |

---

### 2.6 部署与运维工具链不完整

#### 缺失清单

| 缺失项 | 影响 | 优先级 |
|--------|------|--------|
| **Kubernetes 清单** | 无法在 K8s 上标准化部署 | HIGH |
| **Helm Chart** | 无法参数化多环境部署 | HIGH |
| **CI 集成测试** | Docker 镜像发布前不跑测试 | HIGH |
| **镜像漏洞扫描** | 生产镜像可能含 CVE | HIGH |
| **Prometheus ServiceMonitor** | 无法自动发现监控目标 | MEDIUM |
| **Grafana Dashboard JSON** | 无开箱即用的监控面板 | MEDIUM |
| **AlertManager 规则** | 无预配置的告警规则 | MEDIUM |
| **运维 Runbook** | 无故障排查和灾备恢复手册 | MEDIUM |
| **性能基线** | 无 TPC-H 基准测试回归 | MEDIUM |
| **蓝绿/金丝雀部署** | 发布即全量，无灰度能力 | LOW |

#### 健康检查安全隐患

当前 Dockerfile 中健康检查将密码暴露在进程参数列表中：
```dockerfile
HEALTHCHECK CMD flight_sql_client \
    --password "${FLIGHT_PASSWORD:-flight_password}" \  # ← 可通过 ps aux 查看
    --query "SELECT 1" ...
```

应改为使用环境变量或 Unix socket 进行本地健康检查。

---

## 三、锁竞争深度分析

### 3.1 热锁路径

`prepared_statements_mutex_` 的竞争路径：

```
CreatePreparedStatement  ──→ lock(prepared_statements_mutex_) → map 写入
ClosePreparedStatement   ──→ lock(prepared_statements_mutex_) → map 删除
GetFlightInfoPreparedStatement → lock(prepared_statements_mutex_) → map 读取
DoGetPreparedStatement   ──→ lock(prepared_statements_mutex_) → map 读取
DoPutPreparedStatementQuery  → lock(prepared_statements_mutex_) → map 读取
DoPutPreparedStatementUpdate → lock(prepared_statements_mutex_) → map 读取
```

6 个高频操作共享同一把互斥锁，其中 4 个是读操作、2 个是写操作。

### 3.2 优化方案

**阶段 1：读写锁**
```cpp
// 替换
std::mutex prepared_statements_mutex_;
// 为
std::shared_mutex prepared_statements_mutex_;

// 读操作使用 shared_lock
std::shared_lock<std::shared_mutex> guard(prepared_statements_mutex_);

// 写操作使用 unique_lock
std::unique_lock<std::shared_mutex> guard(prepared_statements_mutex_);
```

**阶段 2：分段锁（Sharded Map）**
```cpp
static constexpr size_t kShardCount = 16;
struct Shard {
    std::shared_mutex mutex;
    std::map<std::string, std::shared_ptr<DuckDBStatement>> statements;
};
std::array<Shard, kShardCount> shards_;

size_t GetShardIndex(const std::string& handle) {
    return std::hash<std::string>{}(handle) % kShardCount;
}
```

---

## 四、行业标杆对比

与同类 OLAP 查询服务对比：

| 能力 | 本项目 | Dremio Flight | Trino | ClickHouse HTTP |
|------|--------|--------------|-------|-----------------|
| 连接池 | 无 | 有 | 有 | 有 |
| 查询队列 | 无 | 有（优先级） | 有（资源组） | 有 |
| 结果缓存 | 无 | 有 | 有 | 有 |
| 多租户隔离 | 无 | 有 | 有（资源组） | 有（配额） |
| Prometheus 指标 | 无 | 有 | 有 | 有 |
| 水平扩展 | 无 | 有 | 有（coordinator+worker） | 有（分片） |
| 查询取消 | 有 | 有 | 有 | 有 |
| PS 生命周期管理 | 无 TTL | 有 | 有 | N/A |
| 热更新配置 | 无 | 有 | 有（SIGHUP） | 有 |
| 审计日志 | 无 | 有 | 有 | 有 |
| RBAC | 无 | 有 | 有 | 有 |

---

## 五、升级路线图

### Phase 1：稳固基座（2-3 周）

**目标：支撑 ~1000 并发用户，消除资源泄漏风险**

| 编号 | 任务 | 涉及文件 | 优先级 |
|------|------|---------|--------|
| P1-01 | DuckDB Connection Pool（max=200, idle_timeout=60s） | `duckdb_server.cpp` | **CRITICAL** |
| P1-02 | Prepared Statement TTL（30min）+ 最大数量（10000）+ 后台清理 | `duckdb_server.cpp` | **CRITICAL** |
| P1-03 | 事务 idle timeout（5min 自动 ROLLBACK） | `duckdb_server.cpp` | **CRITICAL** |
| P1-04 | 超时监控线程池化（单线程 + priority_queue） | `duckdb_server.cpp` | **HIGH** |
| P1-05 | `prepared_statements_mutex_` → `std::shared_mutex` | `duckdb_server.cpp` | **HIGH** |
| P1-06 | gRPC 显式配置 thread_pool / max_concurrent_streams | `flight_sql_library.cpp` | **HIGH** |
| P1-07 | 请求背压（连接池满时返回 RESOURCE_EXHAUSTED） | `duckdb_server.cpp` | **MEDIUM** |

### Phase 2：可观测 + 安全加固（2-3 周）

**目标：生产可运维，满足基本安全合规**

| 编号 | 任务 | 涉及文件 | 优先级 |
|------|------|---------|--------|
| P2-01 | Prometheus metrics endpoint（:9090） | `flight_sql_library.cpp`, 新增 `metrics.cpp` | **CRITICAL** |
| P2-02 | 结构化 JSON 日志 + 请求 correlation ID | `flight_sql_library.cpp`, 所有 server 文件 | **HIGH** |
| P2-03 | 认证限流（令牌桶，5 次失败锁 5 分钟） | `flight_sql_security.cpp` | **HIGH** |
| P2-04 | 常量时间密码比较 | `flight_sql_security.cpp` | **HIGH** |
| P2-05 | 审计日志（认证/DDL/DML 操作记录） | 新增 `audit_log.cpp` | **HIGH** |
| P2-06 | TLS 1.2+ 强制 + 密码套件限定 | `flight_sql_library.cpp` | **MEDIUM** |
| P2-07 | Per-user QPS 限制 + 并发查询上限 | `duckdb_server.cpp` | **MEDIUM** |
| P2-08 | 健康检查密码脱敏 | 4 个 Dockerfile | **MEDIUM** |

### Phase 3：弹性部署（3-4 周）

**目标：Kubernetes 原生，自动扩缩，CI/CD 完善**

| 编号 | 任务 | 涉及文件 | 优先级 |
|------|------|---------|--------|
| P3-01 | Kubernetes Deployment + Service + Ingress YAML | 新增 `k8s/` | **HIGH** |
| P3-02 | Helm Chart（参数化多环境部署） | 新增 `helm/` | **HIGH** |
| P3-03 | 读写分离架构（READONLY 副本 + LB） | 架构设计 + K8s 配置 | **HIGH** |
| P3-04 | HPA 自动扩缩（基于 QPS / CPU 指标） | `k8s/hpa.yaml` | **MEDIUM** |
| P3-05 | CI 集成测试（镜像发布前跑测试） | `.github/workflows/` | **HIGH** |
| P3-06 | 镜像漏洞扫描（Trivy） | `.github/workflows/` | **HIGH** |
| P3-07 | Grafana Dashboard JSON | 新增 `monitoring/` | **MEDIUM** |
| P3-08 | AlertManager 告警规则 | 新增 `monitoring/` | **MEDIUM** |
| P3-09 | 运维 Runbook（故障排查/灾备恢复） | 新增 `docs/operations/` | **MEDIUM** |
| P3-10 | 性能基线（TPC-H 回归测试） | 新增 `benchmarks/` | **MEDIUM** |

### Phase 4：规模化演进（按需）

**目标：支撑数万并发，接近行业标杆**

| 编号 | 任务 | 描述 | 优先级 |
|------|------|------|--------|
| P4-01 | 查询结果缓存 | LRU 缓存热点查询结果，减少重复计算 | **HIGH** |
| P4-02 | 查询队列 + 优先级 | 资源组 / 租户隔离，防止大查询饿死小查询 | **HIGH** |
| P4-03 | RBAC 权限体系 | 基于角色的读/写/管理权限 | **HIGH** |
| P4-04 | 多租户支持 | Per-tenant 数据库 / 资源配额 | **MEDIUM** |
| P4-05 | 后端可插拔架构 | Flight SQL 作网关，后端可接 ClickHouse/StarRocks | **MEDIUM** |
| P4-06 | JWT 密钥轮转 | 多密钥支持 + 自动轮转 | **MEDIUM** |
| P4-07 | 配置热更新 | SIGHUP 触发配置重载，无需重启 | **LOW** |
| P4-08 | OpenTelemetry 分布式追踪 | 查询链路端到端追踪 | **MEDIUM** |

---

## 六、技术架构演进蓝图

### 6.1 Phase 1-2 目标架构（单实例增强）

```
                         ┌────────────────────────────────────────┐
                         │         Flight SQL Server              │
                         │                                        │
[Clients] ──gRPC/TLS──→ │  [Auth Middleware]                     │
                         │       ↓ (JWT + Rate Limit)             │
                         │  [Request Router]                      │
                         │       ↓                                │
                         │  [Connection Pool] ←──── max=200       │
                         │       ↓                                │
                         │  [DuckDB Engine]                       │
                         │       ↓                                │
                         │  [Arrow RecordBatch Stream]            │
                         │                                        │
                         │  [Metrics :9090] [Audit Log] [Tracing] │
                         └────────────────────────────────────────┘
```

### 6.2 Phase 3 目标架构（读写分离）

```
                    ┌──────────────────────┐
                    │   gRPC Load Balancer │
                    │   (Envoy / Nginx)    │
                    └──────┬───────┬───────┘
                           │       │
              ┌────────────┘       └────────────┐
              ↓                                  ↓
   ┌──────────────────┐              ┌──────────────────┐ ×N (HPA)
   │  Writer Instance  │              │  Reader Instance  │
   │  (READONLY=0)     │              │  (READONLY=1)     │
   │  - INSERT/UPDATE  │              │  - SELECT only    │
   │  - DDL            │              │  - 无写锁竞争     │
   └────────┬─────────┘              └────────┬─────────┘
            │                                  │
            ↓                                  ↓
   ┌──────────────────┐              ┌──────────────────┐
   │  DuckDB Primary   │──定期同步──→│  DuckDB Readonly  │
   │  (data.duckdb)    │   (rsync)   │  (data-ro.duckdb) │
   └──────────────────┘              └──────────────────┘

   ┌────────────────────────────────────────────────┐
   │  Monitoring Stack                               │
   │  Prometheus → Grafana → AlertManager            │
   │  Fluent Bit → Loki (structured logs)            │
   └────────────────────────────────────────────────┘
```

### 6.3 Phase 4 目标架构（协议网关）

```
                    ┌──────────────────────┐
                    │   gRPC Load Balancer │
                    └──────────┬───────────┘
                               ↓
              ┌────────────────────────────────┐ ×N (无状态，HPA)
              │    Flight SQL Gateway           │
              │    - 协议转换                    │
              │    - 认证/限流/审计              │
              │    - 查询缓存                    │
              │    - 结果 Arrow 序列化           │
              └────────────────┬───────────────┘
                               ↓
              ┌────────────────────────────────┐
              │    Backend OLAP Engine          │
              │    (ClickHouse / StarRocks /    │
              │     DuckDB Cluster / Athena)    │
              └────────────────────────────────┘
```

---

## 七、代码审查遗留项整合

以下为 2026-02-14 代码审查中标记为"需架构决策"的遗留项，纳入本升级规划：

| 审查编号 | 描述 | 纳入阶段 |
|---------|------|---------|
| C07 | SQLite 后端 SQL 注入防护 | 不纳入（SQLite 后端已标记 deprecated） |
| C08 | 常量时间密码比较 + 认证限流 | **Phase 2**（P2-03, P2-04） |
| H04 | 超时线程池化 | **Phase 1**（P1-04） |
| H07 | Prepared Statement TTL / 清理 | **Phase 1**（P1-02） |
| H11 | 第三方依赖 SHA256 校验 | **Phase 3**（纳入 CI 安全扫描） |

---

## 八、风险评估

### 8.1 当前运行风险

| 风险 | 触发条件 | 后果 | 缓解措施 |
|------|---------|------|---------|
| OOM 崩溃 | PS 持续增长无清理 | 服务中断 | Phase 1 P1-02 |
| 线程爆炸 | 大量并发查询带超时 | 系统资源耗尽 | Phase 1 P1-04 |
| 密码暴力破解 | 公网暴露无限流 | 账号被攻破 | Phase 2 P2-03 |
| 事务锁饿死 | 事务不关闭持有锁 | 写入阻塞 | Phase 1 P1-03 |
| 无法定位问题 | 无 metrics/tracing | 故障排查困难 | Phase 2 P2-01/02 |

### 8.2 升级过程风险

| 风险 | 描述 | 缓解措施 |
|------|------|---------|
| 连接池引入回归 | 连接复用可能引入状态污染 | 连接归还前 reset 状态，全量回归测试 |
| 锁优化死锁 | shared_mutex 使用不当 | 严格锁序，TSAN 检测 |
| Metrics 性能开销 | 高频指标采集影响延迟 | 采样 + 异步上报 |
| 读写分离数据延迟 | 副本同步有延迟 | 文档化 eventual consistency 语义 |

---

## 九、验收标准

### Phase 1 完成标准

- [ ] 连接池运行稳定，72 小时压测无连接泄漏
- [ ] PS 数量有上限，超龄自动清理，内存稳定
- [ ] 事务 5 分钟无操作自动回滚
- [ ] 超时线程固定为 1 个，无 detached thread
- [ ] 1000 并发用户下 P99 延迟 < 5s（简单查询）

### Phase 2 完成标准

- [ ] Prometheus 指标可被 scrape，Grafana 面板可用
- [ ] 日志为 JSON 格式，包含 correlation ID
- [ ] 认证失败 5 次自动锁定，可在 metrics 中观测
- [ ] 审计日志记录所有 DDL/DML 操作
- [ ] TLS 1.0/1.1 连接被拒绝

### Phase 3 完成标准

- [ ] `helm install` 一键部署到 Kubernetes
- [ ] 读写分离架构在 K8s 上运行，Reader 可自动扩缩
- [ ] CI 流水线：构建 → 测试 → 扫描 → 发布
- [ ] 运维手册覆盖部署、监控、故障排查、灾备恢复

### Phase 4 完成标准

- [ ] 查询缓存命中率 > 30%（热点查询场景）
- [ ] 多租户资源隔离有效，大查询不影响小查询
- [ ] RBAC 权限体系运行正常
- [ ] 后端可通过配置切换 DuckDB / ClickHouse

---

## 十、附录

### A. 关键源码文件索引

| 文件 | 行数 | 职责 | 升级涉及 |
|------|------|------|---------|
| `src/duckdb/duckdb_server.cpp` | ~1148 | 核心服务逻辑 | Phase 1 重点 |
| `src/duckdb/duckdb_server.h` | ~161 | 服务接口定义 | Phase 1 |
| `src/duckdb/duckdb_statement.cpp` | ~233 | PS 生命周期 | Phase 1 |
| `src/duckdb/duckdb_statement_batch_reader.cpp` | ~114 | Arrow 流式输出 | — |
| `src/duckdb/duckdb_sql_info.cpp` | ~645 | SQL 元数据 | — |
| `src/library/flight_sql_library.cpp` | ~388 | 服务构建/配置 | Phase 1-2 |
| `src/library/flight_sql_security.cpp` | ~229 | JWT 认证 | Phase 2 重点 |
| `src/flight_sql_server.cpp` | ~160 | CLI 入口 | Phase 1-2 |
| `CMakeLists.txt` | ~332 | 构建配置 | Phase 2（新增依赖） |
| `.github/workflows/build-docker-images.yml` | ~210 | CI/CD | Phase 3 重点 |
| `Dockerfile` / `Dockerfile-slim.ci` / `Dockerfile-stage` | — | 容器镜像 | Phase 2-3 |

### B. 已完成的代码审查修复（21/36）

详见 `docs/code-review-report.md`，包含 6/8 CRITICAL、9/12 HIGH 修复。

### C. 测试套件现状

- 29 个测试文件，~150+ 测试用例
- 完整测试套件 212/225 通过
- 13 个失败均为 ADBC 驱动事务协议的已知限制
- Phase 1-2 升级需新增：连接池测试、TTL 测试、限流测试、metrics 端点测试
