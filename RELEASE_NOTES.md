# 版本更新说明 — 企业级特性增强（基于 GizmoSQL 架构参考）

本次更新以 GizmoSQL 为参考，为 Flight SQL Server 引入了多项生产环境所需的企业级特性，涵盖运行时能力、可观测性、安全性和测试覆盖四大方面。

## 一、DuckDB 升级至 v1.4.4

将 DuckDB 后端从 v1.4.1 升级至 v1.4.4，获得最新的安全修复、并发改进和类型系统优化。同时在 Docker 镜像中预安装常用扩展（httpfs、aws、iceberg、icu、json、spatial、fts、inet、excel、delta），服务启动时自动加载，避免首次查询时的冷启动延迟。

## 二、只读模式（--readonly）

新增 `--readonly` 命令行参数，启用后 DuckDB 以只读模式打开数据库。所有写操作（INSERT、UPDATE、DELETE、CREATE TABLE、DROP TABLE）均被拒绝，仅允许 SELECT 和聚合查询。适用于数据分析、BI 报表等需要保护数据完整性的场景。同时 `FLIGHT_SQL_SERVER_READ_ONLY` 元数据信息会根据实际模式动态返回。

**用法：**
```bash
flight_sql_server --backend=duckdb --database-filename=data/my.duckdb --readonly
```

## 三、查询超时（--query-timeout）

新增 `--query-timeout` 参数（单位：秒，默认 0 表示不限制），通过 DuckDB 的 `Connection::Interrupt()` API 实现。当查询执行时间超过设定阈值时，后台计时线程自动中断该查询，防止单个慢查询消耗全部服务器资源。超时中断后，连接仍然可用，后续查询不受影响。该机制同时覆盖了普通查询路径（DoGetStatement）和预编译语句路径（DoGetPreparedStatement）。

**用法：**
```bash
flight_sql_server --backend=duckdb --database-filename=data/my.duckdb --query-timeout=30
```

## 四、结构化日志与系统信息

- 使用 Apache Arrow 的日志框架（`ARROW_LOG`）替换了所有 `std::cout` 输出，支持分级日志（DEBUG/INFO/WARNING/ERROR）
- 新增 `--log-level` 参数控制日志级别
- 服务启动时打印系统信息：操作系统版本、CPU 核心数、总内存大小
- 启动时打印 Apache Arrow 版本、DuckDB 版本、查询超时配置、只读模式状态等关键配置

**启动输出示例：**
```
System: Darwin 25.2.0 arm64
CPU cores: 16
Total memory: 128.0 GB
Apache Arrow version: 16.1.0
DuckDB version: v1.4.4
Query timeout: 30 seconds
DuckDB read-only mode enabled
```

## 五、优雅关闭增强

信号处理从仅监听 `SIGTERM` 扩展为同时监听 `SIGTERM` 和 `SIGINT`，确保在终端中按 Ctrl+C 时也能触发优雅关闭流程。

## 六、GeoArrow 扩展注册

在 spatial 扩展加载后自动调用空间函数注册，使 geometry 列在通过 Flight SQL 导出时使用 GeoArrow 编码格式，与 GeoArrow 生态（如 geopandas、lonboard）无缝对接。

## 七、Bearer Token 认证修复

修复了 `BearerAuthServerMiddlewareFactory` 中的竞态条件 bug — 原实现使用共享的 `isValid_` 标志导致多并发请求时认证状态相互干扰。重构为在 `StartCall()` 中直接验证 JWT token，消除了竞态问题。现在伪造 token 和过期 token 均能正确拒绝。

## 八、CMake 构建健壮性

在所有 `execute_process` 调用中添加了 `COMMAND_ERROR_IS_FATAL ANY`，确保第三方依赖（Arrow、DuckDB、SQLite）构建失败时立即报错终止，而不是静默继续导致后续难以排查的链接错误。

## 九、新增启动脚本参数

`scripts/start_flight_sql.sh` 新增以下环境变量支持：

| 环境变量 | 说明 | 示例 |
|---------|------|------|
| `READONLY` | 设为 `1` 启用只读模式 | `READONLY=1` |
| `QUERY_TIMEOUT` | 查询超时秒数，0 表示不限制 | `QUERY_TIMEOUT=30` |
| `LOG_LEVEL` | 日志级别（debug/info/warn/error） | `LOG_LEVEL=info` |

## 十、测试覆盖大幅增强

在已有 99 个主测试用例的基础上，新增 15 个专项测试用例：

| 测试模块 | 用例数 | 验证内容 |
|---------|-------|---------|
| `test_readonly.py` | 4 | 只读模式下 SELECT 正常、INSERT/CREATE/UPDATE 被拒绝 |
| `test_query_timeout.py` | 3 | 快查询正常、慢查询被中断、中断后连接恢复可用 |
| `test_automated_verification.py` | 5 | 服务版本信息、DuckDB 扩展加载、空间扩展、健康检查、并发连接 |
| `test_geoarrow.py` | 3 | 空间扩展加载、POINT geometry 查询、GeoArrow 编码验证 |

此外增强了已有测试：
- `test_auth_bearer.py` 新增伪造 token 拒绝和过期 token 拒绝测试
- `test_basic_queries.py` 新增 spatial 扩展加载验证

**全部 114 个非压力测试用例均通过。**

## 涉及的核心文件变更

| 文件 | 变更说明 |
|------|---------|
| `src/duckdb/duckdb_server.cpp` | 只读模式、查询超时（Interrupt API）、日志结构化 |
| `src/duckdb/duckdb_server.h` | `Create()` 签名新增 `readonly`、`query_timeout` 参数 |
| `src/duckdb/duckdb_statement.h` | 新增 `GetConnection()` 访问器（用于超时中断） |
| `src/duckdb/duckdb_sql_info.cpp` | `READ_ONLY` 元数据动态化 |
| `src/library/flight_sql_library.cpp` | 系统信息打印、日志级别、GeoArrow、SIGINT、参数传递 |
| `src/library/include/flight_sql_library.h` | 函数签名更新 |
| `src/flight_sql_server.cpp` | 新增 `--readonly`、`--query-timeout`、`--log-level` CLI 参数 |
| `CMakeLists.txt` | `COMMAND_ERROR_IS_FATAL`、构建配置优化 |
| `scripts/start_flight_sql.sh` | 新环境变量支持 |
| `third_party/Arrow_CMakeLists.txt.in` | Arrow 构建配置调整 |
