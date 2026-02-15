# Flight SQL Server — Rust 移植可行性评估与实施方案

> **状态:** Phase 0 PoC 已通过 (2026-02-15)，待审核后进入 Phase 1
> **日期:** 2026-02-15
> **范围:** 将 C++ Flight SQL Server (DuckDB 后端) 完整移植到 Rust
> **预估工作量:** ~22 个工作日 (约 4.5 人周)
>
> **Phase 0 PoC 结果 (核心路径):** 7/7 测试全部通过。Arrow 版本完全兼容 (无需 IPC 桥接)，
> 核心数据路径 DuckDB → FlightDataEncoder → gRPC → ADBC 端到端验证成功。
>
> **Phase 0 扩展验证 (关键集成点):** 4/4 全部通过:
> - V1: Auth Tower Layer — Basic→Bearer 响应头注入，类型检查通过
> - V2: TLS/mTLS — `tls-ring` feature，ServerTlsConfig + client_ca_root 可用
> - V3: DuckDB Interrupt — `Arc<InterruptHandle>` (Send+Sync)，从 tokio async 中断查询成功
> - V4: spawn_blocking — 10 并发异步查询正常，不阻塞 tokio 运行时

---

## 目录

1. [项目现状概览](#1-项目现状概览)
2. [移植的好处](#2-移植的好处)
3. [移植的代价](#3-移植的代价)
4. [可行性判断](#4-可行性判断)
5. [Rust 生态依赖映射](#5-rust-生态依赖映射)
6. [项目结构设计](#6-项目结构设计)
7. [分阶段实施方案](#7-分阶段实施方案)
8. [时间线与里程碑](#8-时间线与里程碑)
9. [风险与缓解](#9-风险与缓解)
10. [决策建议](#10-决策建议)

---

## 1. 项目现状概览

### C++ 代码规模

| 指标 | 数值 |
|------|------|
| C++ 源文件 | 22 个 (.cpp + .h) |
| C++ 代码行数 | ~4,300 行 |
| Python 测试文件 | 31 个模块 |
| Python 测试用例 | 123+ 个 |
| Python 测试代码行数 | ~6,300 行 |

### 核心源文件清单

| 文件 | 行数 | 职责 |
|------|------|------|
| `src/duckdb/duckdb_server.cpp` | 1,476 | DuckDB 后端主逻辑 (28 个 Flight SQL 方法) |
| `src/library/flight_sql_library.cpp` | 399 | 服务器构建器、初始化、TLS 配置 |
| `src/library/flight_sql_security.cpp` | 319 | JWT 认证、限流器、常量时间比较 |
| `src/duckdb/duckdb_statement.cpp` | 243 | Prepared statement 管理 |
| `src/flight_sql_client.cpp` | 242 | CLI 客户端 |
| `src/duckdb/duckdb_sql_info.cpp` | 190 | SQL 元数据信息 |
| `src/flight_sql_server.cpp` | 157 | 服务器 CLI 入口 |
| `src/duckdb/duckdb_statement_batch_reader.cpp` | 117 | Arrow RecordBatch 流式输出 |
| `src/duckdb/duckdb_tables_schema_batch_reader.cpp` | 98 | 元数据 batch reader |
| 其余 13 个头文件 | ~890 | 接口定义 |

### 已实现的 Flight SQL 方法 (28 个)

**语句执行:**
- `GetFlightInfoStatement`, `DoGetStatement`, `DoPutCommandStatementUpdate`

**Prepared Statements:**
- `CreatePreparedStatement`, `ClosePreparedStatement`
- `GetFlightInfoPreparedStatement`, `DoGetPreparedStatement`
- `DoPutPreparedStatementQuery`, `DoPutPreparedStatementUpdate`

**元数据:**
- Catalogs (GetFlightInfo + DoGet)
- Schemas (GetFlightInfo + DoGet)
- Tables (GetFlightInfo + DoGet)
- TableTypes (GetFlightInfo + DoGet)
- PrimaryKeys, ExportedKeys, ImportedKeys, CrossReference (各 GetFlightInfo + DoGet)

**事务:**
- `BeginTransaction`, `EndTransaction`

### 复杂子系统 (10 个)

1. **查询超时看门狗** — 单线程 + 优先队列 + DuckDB Interrupt API
2. **事务管理** — 每事务 mutex、LockedConnection、TransactionLockedStream
3. **Prepared Statement 管理** — TTL (30 min)、资源上限 (10,000)、后台清理
4. **JWT 认证** — Header Auth → Bearer Token 双中间件链
5. **限流器** — 滑动窗口 (10 failures/60s → 300s lockout) + 全局熔断
6. **常量时间比较** — 防时序攻击密码验证
7. **TLS/mTLS** — 证书加载、可选客户端证书验证
8. **DuckDB → Arrow 类型映射** — 双路径 (数据传输 + 参数 schema)
9. **资源限制 + TTL 清理** — 后台线程 (5s 间隔, 30s 事务 TTL)
10. **健康检查** — 独立端口 gRPC health check

### 外部依赖

| 依赖 | 版本 | 用途 |
|------|------|------|
| Apache Arrow | 23.0.0 | Flight SQL 协议、Arrow 数据格式 |
| DuckDB | 1.4.4 | 查询引擎 (12 个静态库) |
| JWT-CPP | 0.7.0 | JWT 签发/验证 |
| Boost | — | program_options (CLI 参数) |
| OpenSSL | — | TLS/mTLS |
| gRPC | (Arrow bundled) | RPC 框架 |
| Protobuf | (Arrow bundled) | 序列化 |
| Abseil | (Arrow bundled) | 基础库 |

---

## 2. 移植的好处

### 2.1 内存安全 — 消除整类 Bug

当前 C++ 代码中的手动生命周期管理模式：

- `shared_ptr` / `weak_ptr` 手动引用计数
- `unique_lock` 手动持有/释放 (`LockedConnection` 模式)
- `TransactionLockedStream` 手工绑定锁到流的生命周期
- `(void)ExecuteSql(...)` 忽略错误的 best-effort 模式

Rust 的所有权系统在**编译期**消除：
- 数据竞争 (data races) — `Send` / `Sync` trait 编译期检查
- 悬垂指针 — 所有权转移后原变量不可访问
- Use-after-free — 生命周期标注保证引用有效性
- 双重释放 — 单一所有者模型

**具体收益:** `LockedConnection` 和 `TransactionLockedStream` 的手动 RAII 模式会被 Rust 的 `Drop` trait + 生命周期系统自动保证正确性，消除忘记释放锁的可能。

### 2.2 并发模型升级

| 维度 | C++ 现状 | Rust 目标 |
|------|---------|-----------|
| 线程管理 | `std::thread` + `std::mutex` 手动管理 | `tokio` 异步运行时，编译期线程安全 |
| gRPC | Arrow bundled gRPC (C++) | `tonic` (原生 Rust，基于 tokio) |
| 超时 | 手写优先队列 + 后台线程 | `tokio::time::timeout` + `tokio::select!` |
| 后台任务 | `std::thread::detach` | `tokio::spawn` + 结构化并发 |
| 资源清理 | 手写后台线程 + sleep 循环 | `tokio::time::interval` + `tokio::spawn` |

### 2.3 依赖管理大幅简化

**C++ 现状 (痛点):**
- CMake `ExternalProject_Add` 下载编译全部依赖
- 首次构建时间 30+ 分钟
- Abseil 循环依赖需特殊处理
- DuckDB 12 个静态库需手动链接
- IDE clang 诊断显示 "file not found" (ExternalProject_Add 的已知问题)

**Rust 目标:**
- `Cargo.toml` 声明依赖，`cargo build` 一步完成
- 增量编译，首次构建 ~5 分钟，后续 <30 秒
- 无 ExternalProject_Add，无手动链接
- IDE (rust-analyzer) 完整类型推导和代码导航

### 2.4 错误处理更健壮

C++ 混用多种错误处理模式：
- `arrow::Status` 返回值
- `std::optional` 空值表示失败
- C++ 异常
- `(void)ExecuteSql(...)` 静默忽略错误

Rust 统一使用 `Result<T, E>` + `?` 算符：
- **编译器强制处理每个错误路径**
- 无法意外忽略 `Result` (编译警告 `#[must_use]`)
- `?` 算符自动传播错误，代码简洁
- `thiserror` / `anyhow` crate 提供优雅的错误类型定义

### 2.5 生态与功能扩展

`arrow-flight` 的 `FlightSqlService` trait 提供 **46 个可覆盖方法**，比 C++ 版的虚方法接口更完整，包括当前 C++ 版尚未实现的功能：

- Substrait 查询计划 (`get_flight_info_substrait_plan`, `do_put_substrait_plan`)
- 查询取消 (`do_action_cancel_query`)
- Savepoint (`do_action_begin_savepoint`, `do_action_end_savepoint`)
- 批量数据导入 (`do_put_statement_ingest`)
- XDBC 类型信息 (`do_get_xdbc_type_info`)
- 自定义 Action 扩展 (`list_custom_actions`, `do_action_fallback`)

### 2.6 部署优势

| 维度 | C++ | Rust |
|------|-----|------|
| 二进制依赖 | OpenSSL, libc 动态链接 | 单二进制, rustls (纯 Rust TLS) |
| Docker 基础镜像 | debian/ubuntu (需要 libssl) | `scratch` 或 `distroless` (~10MB) |
| 交叉编译 | CMake toolchain 配置复杂 | `cross` 工具一行命令 |
| 静态链接 | 手动配置 `-static` | 默认 musl target 即静态链接 |

### 2.7 性能预期

- 零成本抽象，无虚函数调度开销
- 异步 I/O 天然适合 Flight SQL 流式 gRPC 场景
- 无 GC 停顿，延迟可预测
- 实际瓶颈在 DuckDB 查询执行，语言层面差异可忽略

---

## 3. 移植的代价

### 3.1 [高风险] Arrow 版本对齐问题

**这是最大的技术风险。**

- `duckdb-rs` 1.4.4 内部打包 Arrow ~53.x
- `arrow-flight` 当前版本 57.x
- 两者的 `RecordBatch` 是不同版本的同名结构体，**不能直接互传**

**解决方案 (按优先级):**

| 方案 | 可行性 | 性能影响 | 工作量 |
|------|--------|---------|--------|
| A: Arrow IPC 桥接 | 确定可行 | ~5-10% 额外拷贝 | 1 天 |
| B: 等 duckdb-rs 更新 Arrow 版本 | 不确定时间线 | 无 | 0 |
| C: Fork duckdb-rs 对齐版本 | 可行但需维护 | 无 | 2-3 天 |
| D: 使用 DuckDB C API (FFI) | 确定可行 | 无 | 3-5 天 |

**建议:** Phase 0 先用方案 A 做 PoC，确认可行后正式启动。后续可优化为方案 B/C。

### 3.2 [中风险] 开发时间投入

- 预估重写工作量: **22 个工作日 (约 4.5 人周)**
- C++ 4,300 行 → Rust 预估 3,500-4,000 行
- Python 测试套件 100% 复用，无需重写
- 新增 Rust 单元测试约 500-800 行

### 3.3 [中风险] 团队学习曲线

如果团队主要是 C++ 背景，需要学习：
- 所有权 (Ownership) / 借用 (Borrowing) / 生命周期 (Lifetime)
- `async/await` + `tokio` 异步编程模型
- Trait 系统 (类似 C++ concepts 但更强)
- 错误处理模式 (`Result<T, E>` + `?`)

**缓解:** C++ 开发者通常比其他语言开发者更快上手 Rust (已有手动内存管理的心智模型)。

### 3.4 [低风险] SQLite 后端

当前 SQLite 后端已标记为 deprecated (`BUILD_SQLITE_BACKEND=OFF`)。

**建议:** Rust 版中**不移植 SQLite 后端**，专注 DuckDB。如未来需要，`rusqlite` 是成熟选择。

### 3.5 [低风险] 功能平等验证

- 28 个 Flight SQL 方法需逐一验证行为一致
- 限流器、超时看门狗等自定义逻辑需重写
- 但 Rust 实现会更简洁 (tokio 原语替代手写线程管理)

---

## 4. 可行性判断

### 结论: 完全可行，推荐执行

| 评估维度 | 状态 | 说明 |
|---------|------|------|
| FlightSqlService trait | 成熟 | 46 方法，production-ready |
| duckdb-rs Arrow 集成 | 成熟 | 原生 `query_arrow()` 返回 RecordBatch |
| JWT 认证 | 成熟 | `jsonwebtoken` 9.x/10.x，完整算法支持 |
| TLS/mTLS | 成熟 | `tonic` 原生支持，API 简洁 |
| 参考实现 | 存在 | DataFusion Flight SQL Server, InfluxDB 3 |
| Arrow 版本对齐 | **已验证** | duckdb 1.4.4 (arrow ^56) + arrow-flight 56.x **完全兼容** |

**核心依据:**
- InfluxDB 3 (GA 2025-04) 已证明 Rust Flight SQL server 在生产环境的可行性
- `datafusion-flight-sql-server` crate (v0.4.11) 提供可直接参考的架构
- 代码规模适中 (4,300 行)，不是巨大的重写工程
- 测试套件 100% 复用，降低回归风险

---

## 5. Rust 生态依赖映射

### C++ → Rust 依赖对照

| C++ 依赖 | Rust 替代 | 版本 | 成熟度 |
|----------|-----------|------|--------|
| Apache Arrow 23.0.0 | `arrow` crate | 57.x | 稳定 |
| Arrow Flight SQL | `arrow-flight` (feature: `flight-sql`) | 57.x | 稳定 |
| gRPC (Arrow bundled) | `tonic` (feature: `tls-ring`) | 0.13.x | 稳定 |
| Protobuf (Arrow bundled) | `prost` (tonic 内置) | 0.13.x | 稳定 |
| DuckDB 1.4.4 | `duckdb` crate | 1.4.4 | 稳定 |
| JWT-CPP 0.7.0 | `jsonwebtoken` | 10.x | 稳定 |
| Boost.program_options | `clap` (derive) | 4.x | 稳定 |
| OpenSSL (TLS) | `rustls` (tonic 内置) | — | 稳定 |
| std::thread/mutex | `tokio` | 1.x | 稳定 |
| — (手写日志) | `tracing` + `tracing-subscriber` | 0.1/0.3 | 稳定 |
| — (手写 DashMap) | `dashmap` | 6.x | 稳定 |

### 完整 Cargo.toml 依赖

```toml
[dependencies]
# Arrow ecosystem (56.x — aligned with duckdb 1.4.4's arrow ^56 dependency)
arrow = { version = "56", features = ["ipc"] }
arrow-flight = { version = "56", features = ["flight-sql"] }
arrow-schema = "56"
arrow-array = "56"

# gRPC (0.13 — matches arrow-flight 56.x's tonic dependency)
tonic = "0.13"
tonic-health = "0.13"
prost = "0.13"

# Async runtime
tokio = { version = "1", features = ["full"] }
futures = "0.3"

# DuckDB (1.4.4 depends on arrow ^56 — version-aligned with arrow-flight)
duckdb = { version = "1.4.4", features = ["bundled"] }

# Auth
jsonwebtoken = "9"
subtle = "2"               # 常量时间比较

# CLI & Config
clap = { version = "4", features = ["derive", "env"] }
uuid = { version = "1", features = ["v4"] }

# Logging
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }

# Utilities
dashmap = "6"               # 并发 HashMap
bytes = "1"
once_cell = "1"
thiserror = "2"
anyhow = "1"
```

---

## 6. 项目结构设计

```
flight-sql-server-rs/
├── Cargo.toml                          # workspace 根配置
├── crates/
│   ├── server/                         # 核心服务实现
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs                  # 公共 API 导出
│   │       ├── duckdb_backend.rs       # DuckDB FlightSqlService 实现 (对应 duckdb_server.cpp)
│   │       ├── auth.rs                 # JWT 认证中间件 (对应 flight_sql_security.cpp)
│   │       ├── rate_limiter.rs         # 滑动窗口限流器
│   │       ├── timeout.rs             # 查询超时管理 (tokio::time)
│   │       ├── transaction.rs          # 事务管理 (所有权绑定生命周期)
│   │       ├── prepared.rs             # Prepared statement 管理
│   │       ├── type_mapping.rs         # DuckDB → Arrow 类型映射 (双路径)
│   │       ├── sql_info.rs             # SqlInfo 元数据
│   │       ├── config.rs              # CLI 参数 + 环境变量 (clap derive)
│   │       ├── error.rs               # 统一错误类型 (thiserror)
│   │       └── health.rs              # 健康检查端点
│   │
│   ├── bin/                            # 可执行文件
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── server.rs              # flight_sql_server 入口 (对应 flight_sql_server.cpp)
│   │       └── client.rs             # flight_sql_client 入口 (对应 flight_sql_client.cpp)
│   │
│   └── bridge/                         # Arrow 版本桥接 (如需要)
│       ├── Cargo.toml
│       └── src/
│           └── lib.rs                  # duckdb Arrow ↔ arrow-flight Arrow 转换
│
├── scripts/
│   ├── tests/                          # 复用现有 Python 测试 (31 个模块)
│   ├── test_flight_sql.sh              # 集成测试脚本 (修改为启动 Rust 二进制)
│   └── create_duckdb_database_file.py
├── tls/                                # TLS 证书 (复用)
├── data/                               # 测试数据 (复用)
├── Dockerfile                          # 多阶段构建
└── README.md
```

### C++ → Rust 文件对照

| C++ 文件 | Rust 文件 | 行数变化预估 |
|----------|-----------|-------------|
| `duckdb_server.cpp` (1,476 行) | `duckdb_backend.rs` | ~1,200 行 |
| `flight_sql_security.cpp` (319 行) | `auth.rs` + `rate_limiter.rs` | ~250 行 |
| `flight_sql_library.cpp` (399 行) | `config.rs` + `lib.rs` | ~200 行 |
| `duckdb_statement.cpp` (243 行) | `prepared.rs` | ~180 行 |
| `duckdb_sql_info.cpp` (190 行) | `sql_info.rs` | ~150 行 |
| `duckdb_statement_batch_reader.cpp` (117 行) | (内嵌 duckdb_backend.rs) | — |
| `duckdb_tables_schema_batch_reader.cpp` (98 行) | (内嵌 duckdb_backend.rs) | — |
| `flight_sql_server.cpp` (157 行) | `bin/server.rs` | ~80 行 |
| `flight_sql_client.cpp` (242 行) | `bin/client.rs` | ~180 行 |
| — (新增) | `transaction.rs` | ~200 行 |
| — (新增) | `timeout.rs` | ~100 行 |
| — (新增) | `type_mapping.rs` | ~150 行 |
| — (新增) | `error.rs` | ~60 行 |
| — (新增) | `health.rs` | ~40 行 |
| — (新增) | `bridge/lib.rs` | ~80 行 |

**预估总行数: ~2,870 行** (不含测试)

---

## 7. 分阶段实施方案

### Phase 0: 准备与 PoC 验证 (2 天)

**目标:** 验证 Arrow 版本桥接可行性，搭建项目骨架。

**任务:**
1. 创建 Rust workspace 项目结构
2. **关键验证:** 编写 PoC 确认 `duckdb-rs` 的 `query_arrow()` 返回的 `RecordBatch` 能正确传递给 `arrow-flight` 的 `FlightDataEncoder`
3. 如果版本不对齐，实现 IPC 桥接 (`bridge/lib.rs`)
4. 配置 CI (GitHub Actions: `cargo build`, `cargo test`, `cargo clippy`)

**PoC 代码 (核心验证点):**
```rust
use duckdb::Connection;
use arrow_flight::encode::FlightDataEncoderBuilder;

#[tokio::test]
async fn test_arrow_version_bridge() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("CREATE TABLE t(x INT); INSERT INTO t VALUES (1),(2),(3);").unwrap();

    let mut stmt = conn.prepare("SELECT * FROM t").unwrap();
    let batches: Vec<_> = stmt.query_arrow([]).unwrap().collect();

    // 关键: 这一步是否能编译通过？
    let encoder = FlightDataEncoderBuilder::new()
        .with_schema(batches[0].schema())
        .build(futures::stream::iter(batches.into_iter().map(Ok)));

    // 如果编译失败 → 需要 IPC 桥接
    // 如果编译通过 → 版本兼容，无需桥接
}
```

**退出条件:** Arrow 版本桥接方案确认可行。

---

### Phase 1: 核心骨架 — 查询执行 (3-4 天)

**目标:** 服务器启动，Basic Auth → JWT 握手，简单 SELECT 返回结果。

**实现范围:**

```rust
// src/duckdb_backend.rs — 核心结构
pub struct DuckDBFlightSqlServer {
    db: Arc<Mutex<duckdb::Connection>>,
    config: ServerConfig,
}

#[tonic::async_trait]
impl FlightSqlService for DuckDBFlightSqlServer {
    type FlightService = DuckDBFlightSqlServer;

    // Phase 1 实现的方法:
    async fn do_handshake(...) -> ...;                    // Basic Auth → JWT
    async fn get_flight_info_statement(...) -> ...;       // SELECT 查询 FlightInfo
    async fn do_get_statement(...) -> ...;                // 流式返回查询结果
    async fn do_put_statement_update(...) -> ...;         // INSERT/UPDATE/DELETE
    fn register_sql_info(&self, id: i32, result: &SqlInfo);
}
```

```rust
// src/bin/server.rs — 入口
#[derive(Parser)]
struct ServerConfig {
    #[arg(short = 'H', long, env = "FLIGHT_HOSTNAME", default_value = "0.0.0.0")]
    hostname: String,

    #[arg(short, long, default_value = "31337")]
    port: u16,

    #[arg(short = 'D', long, env = "DATABASE_FILENAME")]
    database_filename: String,

    #[arg(short = 'T', long)]
    tls: Option<Vec<String>>,  // cert, key

    #[arg(long, env = "FLIGHT_USERNAME", default_value = "flight_username")]
    username: String,

    // FLIGHT_PASSWORD 从环境变量读取 (不接受 CLI 参数)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::init();
    let config = ServerConfig::parse();
    let service = DuckDBFlightSqlServer::new(&config)?;

    let mut builder = tonic::transport::Server::builder();
    if let Some(tls) = config.tls_config()? {
        builder = builder.tls_config(tls)?;
    }

    builder
        .add_service(FlightServiceServer::new(service))
        .serve(config.listen_addr())
        .await?;
    Ok(())
}
```

**验证:** 使用现有 `test_basic_queries.py` 的 8 个测试。

---

### Phase 2: Prepared Statements + 参数绑定 (2-3 天)

**目标:** 完整的 prepared statement 生命周期。

**实现范围 (6 个方法):**
- `do_action_create_prepared_statement`
- `do_action_close_prepared_statement`
- `get_flight_info_prepared_statement`
- `do_get_prepared_statement`
- `do_put_prepared_statement_query`
- `do_put_prepared_statement_update`

**关键设计:**
```rust
// src/prepared.rs
struct PreparedEntry {
    sql: String,
    parameter_schema: SchemaRef,
    result_schema: SchemaRef,
    created_at: Instant,
    transaction_id: Option<String>,
}

pub struct PreparedStatementManager {
    statements: DashMap<String, PreparedEntry>,
    max_statements: usize,  // 10,000
    ttl: Duration,          // 30 min
}
```

**重点:** 参数 schema 路径的类型映射 (`type_mapping.rs`) — 这是 C++ 版曾出现 bug 的双代码路径，Rust 版需要在此路径上增加单元测试覆盖。

**验证:** `test_prepared_statements.py` (10 测试) + `test_param_schema.py` (6 测试)

---

### Phase 3: 元数据查询 (2 天)

**目标:** 完整的 Flight SQL 元数据 API。

**实现范围 (12 个方法):**
- GetFlightInfo + DoGet: Catalogs, Schemas, Tables, TableTypes
- GetFlightInfo + DoGet: PrimaryKeys, ExportedKeys, ImportedKeys, CrossReference

**验证:** `test_metadata.py` (4 测试) + `test_sql_info_compliance.py`

---

### Phase 4: 事务管理 (2-3 天)

**目标:** 完整的事务隔离与生命周期管理。

**关键设计 — Rust 所有权替代 C++ 手动锁管理:**

```rust
// src/transaction.rs
// Rust 的所有权系统天然解决 C++ 中 LockedConnection 的手动锁管理问题

struct TransactionEntry {
    connection: duckdb::Connection,  // 独占所有权，非共享
    created_at: Instant,
    last_used: Instant,
}

pub struct TransactionManager {
    transactions: DashMap<String, Arc<Mutex<TransactionEntry>>>,
    max_transactions: usize,  // 10,000
    ttl: Duration,            // 30s
}

impl TransactionManager {
    /// 获取事务连接 — 返回 MutexGuard，生命周期自动管理
    pub async fn get_connection(&self, txn_id: &str)
        -> Result<OwnedMutexGuard<TransactionEntry>, Status>
    {
        let entry = self.transactions.get(txn_id)
            .ok_or_else(|| Status::not_found("Transaction not found"))?
            .clone();
        Ok(entry.lock_owned().await)
    }
}

// 流式结果绑定事务生命周期 — Rust 生命周期代替 C++ TransactionLockedStream
struct TransactionBoundStream<S: Stream> {
    inner: S,
    _guard: OwnedMutexGuard<TransactionEntry>,  // Drop 时自动释放锁
}
```

**验证:** `test_transactions.py` (9 测试) + `test_snapshot_isolation.py` (9 测试)

---

### Phase 5: 生产加固 (2-3 天)

**5.1 查询超时**
```rust
// src/timeout.rs — 用 tokio 原语替代 C++ 手写优先队列
pub async fn execute_with_timeout<F, T>(
    conn: &Connection,
    timeout_duration: Duration,
    query_fn: F,
) -> Result<T, Status>
where
    F: Future<Output = Result<T, duckdb::Error>> + Send,
{
    tokio::select! {
        result = query_fn => result.map_err(|e| Status::internal(e.to_string())),
        _ = tokio::time::sleep(timeout_duration) => {
            conn.interrupt();  // DuckDB Interrupt API
            Err(Status::cancelled("Query timeout"))
        }
    }
}
```

**5.2 限流器**
```rust
// src/rate_limiter.rs
pub struct RateLimiter {
    peers: DashMap<String, PeerState>,
    config: RateLimitConfig,
}

struct PeerState {
    failures: VecDeque<Instant>,
    locked_until: Option<Instant>,
}

struct RateLimitConfig {
    max_failures: usize,        // 10
    window: Duration,           // 60s
    lockout: Duration,          // 300s
    global_max_failures: usize, // 100
    global_lockout: Duration,   // 60s
    max_tracked_peers: usize,   // 10,000
}
```

**5.3 其他加固项:**
- 常量时间比较: `subtle::ConstantTimeEq` (替代手写 `ConstantTimeCompare`)
- 资源上限: prepared statements / transactions 数量限制
- 后台清理: `tokio::spawn` + `tokio::time::interval` (5s 间隔)
- 结构化日志: `tracing` 替代手写日志
- 健康检查: `tonic-health` crate
- 禁用 runtime INSTALL: DuckDB 配置 `autoinstall=false`

**验证:** `test_production_hardening.py` (11 测试) + `test_auth_*.py` (8 测试)

---

### Phase 6: 测试与性能验证 (2-3 天)

**6.1 集成测试 — 复用 Python 测试套件**

修改 `scripts/test_flight_sql.sh`，将启动的二进制从 C++ 版替换为 Rust 版:
```bash
# 原: ./build/flight_sql_server ...
# 改: ./target/release/flight_sql_server ...
```

全部 31 个 Python 测试模块、123+ 测试用例直接复用。

**6.2 Rust 单元测试**

为关键模块添加 `#[tokio::test]` 单元测试:
- `type_mapping.rs` — 覆盖双路径类型映射
- `rate_limiter.rs` — 滑动窗口逻辑
- `transaction.rs` — 事务生命周期
- `auth.rs` — JWT 签发/验证

**6.3 性能基准测试**

```toml
[dev-dependencies]
criterion = { version = "0.5", features = ["async_tokio"] }
```

对比测试项:
- 简单 SELECT 吞吐量 (TPS)
- 流式大结果集传输速率 (MB/s)
- 并发连接建立延迟 (p50/p99)
- 内存占用 (RSS)

---

### Phase 7: Docker + CI + 收尾 (1-2 天)

**7.1 Dockerfile (多阶段构建)**
```dockerfile
FROM rust:1.82 AS builder
WORKDIR /app
COPY . .
RUN cargo build --release --bin flight_sql_server

FROM gcr.io/distroless/cc-debian12
COPY --from=builder /app/target/release/flight_sql_server /
COPY --from=builder /app/data/ /data/
COPY --from=builder /app/tls/ /tls/
ENTRYPOINT ["/flight_sql_server"]
```

**7.2 CI Pipeline (GitHub Actions)**
```yaml
jobs:
  build:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: dtolnay/rust-toolchain@stable
      - run: cargo build --release
      - run: cargo test
      - run: cargo clippy -- -D warnings

  integration:
    needs: build
    steps:
      - run: pip install -r requirements.txt
      - run: ./scripts/test_flight_sql.sh
```

**7.3 收尾工作:**
- 更新 README.md (构建说明、运行方式)
- CLI 参数保持与 C++ 版完全兼容 (相同的 flag 和环境变量)
- Docker 镜像 tag 命名和推送

---

## 8. 时间线与里程碑

| Phase | 工作量 | 累计 | 关键交付物 | 验证标准 |
|-------|--------|------|-----------|---------|
| 0: PoC + 骨架 | 2 天 | 2 天 | Arrow 版本桥接验证通过 | PoC 编译运行，RecordBatch 正确传输 |
| 1: 核心查询 | 4 天 | 6 天 | SELECT/DML 端到端通过 | `test_basic_queries.py` 8 测试全过 |
| 2: Prepared Stmt | 3 天 | 9 天 | 参数化查询完整实现 | `test_prepared_statements.py` 10 测试全过 |
| 3: 元数据 | 2 天 | 11 天 | 元数据 API 完整实现 | `test_metadata.py` 4 测试全过 |
| 4: 事务 | 3 天 | 14 天 | 事务隔离完整实现 | `test_transactions.py` 9 测试全过 |
| 5: 生产加固 | 3 天 | 17 天 | 限流/超时/资源限制 | `test_production_hardening.py` 11 测试全过 |
| 6: 测试验证 | 3 天 | 20 天 | 全部 123+ 测试通过 | Python 测试套件 + Rust 单元测试 |
| 7: Docker + CI | 2 天 | 22 天 | CI 绿色，镜像可发布 | GitHub Actions 全过 |

**总计: 22 个工作日 (~4.5 人周)**

---

## 9. 风险与缓解

| # | 风险 | 影响 | 概率 | 缓解策略 |
|---|------|------|------|---------|
| R1 | ~~Arrow 版本不对齐~~ **已消除** | ~~高~~ | ~~中~~ | **PoC 验证通过**: duckdb 1.4.4 (arrow ^56) + arrow-flight 56.x 完全兼容，零拷贝，无需 IPC 桥接 |
| R2 | duckdb-rs 缺少某些 DuckDB C API 功能 | 中 | 低 | 可通过 FFI (`libduckdb-sys`) 直接调用 C API |
| R3 | ~~tonic 中间件模型差异~~ **已消除** | ~~中~~ | ~~低~~ | **PoC V1 验证通过**: Tower Layer 可修改响应头，Basic→Bearer 认证模式可行 |
| R4 | 性能回归 (Rust vs C++) | 中 | 极低 | Phase 6 做 criterion 基准对比，瓶颈在 DuckDB 引擎层 |
| R5 | ~~ADBC 客户端行为差异~~ **已消除** | ~~低~~ | ~~低~~ | **PoC 验证通过**: 7/7 ADBC 端到端测试通过 |
| R6 | ~~duckdb-rs 线程安全模型~~ **已消除** | ~~中~~ | ~~低~~ | **PoC V3/V4 验证通过**: `Arc<Mutex<Connection>>` + `spawn_blocking` + `InterruptHandle` (Send+Sync) |

### R1 深度分析: Arrow 版本桥接

如果 `duckdb-rs` 内置的 Arrow 版本与 `arrow-flight` 不兼容，桥接方案如下:

```rust
// crates/bridge/src/lib.rs
use arrow_ipc::writer::StreamWriter;
use arrow_ipc::reader::StreamReader;

/// 将 duckdb::arrow::RecordBatch 转换为 arrow::RecordBatch
pub fn bridge_record_batch(
    duckdb_batch: &duckdb::arrow::record_batch::RecordBatch,
) -> Result<arrow::record_batch::RecordBatch, ArrowError> {
    // 1. duckdb batch → IPC bytes
    let mut buf = Vec::new();
    {
        let mut writer = duckdb::arrow::ipc::writer::StreamWriter::try_new(
            &mut buf,
            &duckdb_batch.schema(),
        )?;
        writer.write(duckdb_batch)?;
        writer.finish()?;
    }

    // 2. IPC bytes → arrow-flight batch
    let reader = arrow::ipc::reader::StreamReader::try_new(
        std::io::Cursor::new(buf),
        None,
    )?;
    let batches: Vec<_> = reader.collect::<Result<_, _>>()?;
    Ok(batches.into_iter().next().unwrap())
}
```

开销: 一次序列化 + 一次反序列化，典型场景约 5-10% CPU 开销。对于大结果集流式传输，此开销可忽略 (网络 I/O 是瓶颈)。

---

## 10. 决策建议

### 推荐: 执行移植

| 维度 | 评分 (1-5) | 说明 |
|------|-----------|------|
| 技术可行性 | 5 | 所有核心依赖均有成熟 Rust crate |
| 收益/成本比 | 4 | 22 天投入，换取长期维护性和安全性提升 |
| 风险可控性 | 4 | 唯一高风险项 (Arrow 版本) 有明确解决路径 |
| 生态成熟度 | 5 | InfluxDB 3 已证明生产可行性 |
| 测试安全网 | 5 | 123+ Python 测试 100% 复用 |

### 启动前提条件

1. **Phase 0 PoC 通过** — Arrow 版本桥接验证成功
2. **团队确认** — 至少 1 人有 Rust 异步编程经验 (或愿意投入学习)
3. **并行运行** — C++ 版继续维护直到 Rust 版通过全部测试

### 不移植的风险

- C++ 版的手动内存管理和锁管理将持续是维护负担
- CMake ExternalProject_Add 构建链的脆弱性 (Abseil 循环依赖等)
- 随着功能扩展 (Substrait, Savepoint, Bulk Ingest)，C++ 版的代码复杂度将快速增长

---

*文档结束。待审核后按 Phase 0-7 顺序执行。*
