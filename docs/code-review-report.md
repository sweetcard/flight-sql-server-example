# Flight SQL Server 生产就绪性代码审查报告

**审查日期：** 2026-02-14
**审查分支：** `duckdb_v1.4.4_gizmosql_arrow23`
**审查范围：** 全部 C++ 源码（29 个文件，~6333 行）、Dockerfile（4 个）、CI/CD、测试套件
**审查团队：** 5 个专家方向 — C++ 并发与内存安全、DuckDB/OLAP 架构、安全认证、构建部署、Flight SQL 协议合规

---

## 一、总体评估

**当前状态：NOT PRODUCTION-READY**

| 严重等级 | 数量 | 影响 |
|----------|------|------|
| CRITICAL | 8 | 导致崩溃、数据错误、安全漏洞 |
| HIGH | 12 | 影响正确性、稳定性、安全性 |
| MEDIUM | 16 | 影响可维护性、性能、合规性 |

数据传输核心路径（DuckDB 原生 Arrow 导出）设计合理，事务支持、TLS/mTLS、JWT 认证等基础架构完整。
问题集中在：元数据正确性、边缘场景下的空指针安全、prepared statement 生命周期管理、安全加固。

---

## 二、CRITICAL 问题（必须修复）

### C01. SQL 关键字/函数列表缺少逗号 — 字符串拼接 Bug

**文件：** `src/duckdb/duckdb_sql_info.cpp:62-645`
**置信度：** 98%（多位专家独立发现）

C++ 相邻字符串字面量在没有逗号分隔时会被编译器自动拼接。当前 `SQL_KEYWORDS`、`SQL_NUMERIC_FUNCTIONS`、`SQL_STRING_FUNCTIONS` 三个列表中的所有字符串都没有逗号：

```cpp
// 当前代码（BUG）
SqlInfoResult(std::vector<std::string>({"ABORT_P"
                                        "ABSOLUTE_P"   // ← 与上一行拼接
                                        "ACCESS"       // ← 继续拼接
                                        ...}))

// 结果：vector 只有 1 个元素 = "ABORT_PABSOLUTE_PACCESS..."
// 预期：vector 有 ~470 个独立元素
```

**影响：** 所有查询 `GetSqlInfo` 的客户端获取到的关键字、数值函数、字符串函数列表都是错误的。破坏 JDBC/ODBC 桥接工具的 SQL 自动补全和能力发现。

**修复方案：** 在每个字符串之间添加逗号分隔符：
```cpp
{"ABORT_P",
 "ABSOLUTE_P",
 "ACCESS",
 ...}
```

---

### C02. decimal128 精度/标度参数顺序颠倒

**文件：** `src/duckdb/duckdb_statement.cpp:49`
**置信度：** 95%

```cpp
case duckdb::LogicalTypeId::DECIMAL: {
    uint8_t width = 0;    // width = 精度（总位数）
    uint8_t scale = 0;    // scale = 小数位数
    bool dec_properties = duckdb_type.GetDecimalProperties(width, scale);
    return decimal128(scale, width);  // BUG: Arrow API 签名是 decimal128(precision, scale)
}
```

Arrow 的 `decimal128(int32_t precision, int32_t scale)` 第一个参数是精度、第二个是标度。
当前代码将二者颠倒：DuckDB `DECIMAL(18,2)` 会被报告为 Arrow `decimal128(2, 18)` — 精度为 2、标度为 18，这是非法值。

**影响：** 所有 DECIMAL 类型的 prepared statement 参数 schema 错误，客户端无法正确解释 DECIMAL 参数。

**修复方案：**
```cpp
return decimal128(width, scale);  // width = precision, scale = scale
```

---

### C03. ExecuteUpdate 空指针解引用 — 服务器崩溃

**文件：** `src/duckdb/duckdb_statement.cpp:186-190`
**置信度：** 90%

```cpp
arrow::Result<int64_t> DuckDBStatement::ExecuteUpdate() {
    ARROW_RETURN_NOT_OK(Execute());
    auto result = FetchResult();
    return result->get()->num_rows();  // (a) 未检查 result 是否为 Error
                                        // (b) 内部 shared_ptr 可能为 null
}
```

两个问题叠加：
1. `FetchResult()` 返回 `arrow::Result<shared_ptr<RecordBatch>>`，如果是 Error 状态，`operator->()` 会触发 abort
2. 即使成功返回，当 DuckDB 的 `data_chunk` 为 null（DDL 语句、被中断的查询），`shared_ptr` 内部为 null，`->num_rows()` 是未定义行为

**影响：** DDL 语句（CREATE/DROP）、被超时中断的查询、以及某些返回空结果的 DML 通过此路径执行时会导致服务器崩溃。

**修复方案：**
```cpp
arrow::Result<int64_t> DuckDBStatement::ExecuteUpdate() {
    ARROW_RETURN_NOT_OK(Execute());
    ARROW_ASSIGN_OR_RAISE(auto batch, FetchResult());
    if (batch == nullptr) {
        return 0;
    }
    return batch->num_rows();
}
```

---

### C04. bind_parameters 从不清除 — 参数跨执行累积

**文件：** `src/duckdb/duckdb_server.cpp:221`（`SetParametersOnDuckDBStatement` 函数）
**置信度：** 90%

```cpp
Status SetParametersOnDuckDBStatement(std::shared_ptr<DuckDBStatement> stmt,
                                       FlightMessageReader *reader) {
    while (true) {
        // ...
        stmt->bind_parameters.push_back(ArrowScalarToDuckDBValue(scalar));
        // ← 从不 clear()，参数只增不减
    }
    return Status::OK();
}
```

Flight SQL 协议流程为：`DoPut`（绑定参数）→ `DoGet`（执行）→ `DoPut`（绑定新参数）→ `DoGet`（执行）。
当同一个 prepared statement 被复用时，第二次 `DoPut` 的参数会被 `push_back` 到第一次参数之后，DuckDB 执行时会看到双倍的参数数量。

**影响：** 复用 prepared statement 时参数绑定错误，可能导致查询失败或返回错误结果。

**修复方案：** 在函数开头添加清除操作：
```cpp
Status SetParametersOnDuckDBStatement(...) {
    stmt->bind_parameters.clear();  // ← 添加
    while (true) {
        // ...
    }
}
```

---

### C05. Prepared Statement 并发竞态条件

**文件：** `src/duckdb/duckdb_server.cpp:674-712`（`DoGetPreparedStatement`）
**置信度：** 85%

```cpp
arrow::Result<std::unique_ptr<FlightDataStream>> DoGetPreparedStatement(...) {
    std::shared_ptr<DuckDBStatement> statement;
    {
        std::scoped_lock guard(prepared_statements_mutex_);
        statement = search->second;  // 获取共享指针
    }
    // ← mutex 已释放，statement 被并发访问
    // bind_parameters 和 query_result_ 都是可变成员，无同步保护
    ARROW_ASSIGN_OR_RAISE(auto reader, DuckDBStatementBatchReader::Create(statement))
}
```

同一个 prepared statement handle 可被多个 gRPC 线程同时持有。mutex 仅保护 map 查找，之后的执行阶段（修改 `bind_parameters`、写入 `query_result_`）完全无锁。

**影响：** 并发使用同一 prepared statement handle 时，数据竞争可能导致参数混乱、结果混淆、甚至崩溃。

**修复方案：**
- 方案 A：在 `DoGet` 时克隆 statement（从同一 SQL 创建新的 PreparedStatement）
- 方案 B：为每个 statement 添加独立的 mutex
- 方案 C：改为 per-execution 创建新连接和 statement

---

### C06. 虚假能力声明 — Substrait 和 Cancel

**文件：** `src/duckdb/duckdb_sql_info.cpp:39,43`
**置信度：** 92%

```cpp
{SqlInfoOptions::SqlInfo::FLIGHT_SQL_SERVER_SUBSTRAIT, SqlInfoResult(true)},  // 未实现
{SqlInfoOptions::SqlInfo::FLIGHT_SQL_SERVER_CANCEL, SqlInfoResult(true)},     // 未实现
```

服务器声称支持 Substrait 计划执行和查询取消，但实际未覆写 `GetFlightInfoSubstraitPlan`、`DoGetSubstraitPlan` 或 `CancelQuery` 方法。客户端尝试使用这些功能时会收到 `Unimplemented` 错误。

**影响：** 违反 Flight SQL 协议契约。依赖能力声明的客户端（JDBC 驱动、BI 工具）会在运行时失败。

**修复方案：**
```cpp
{SqlInfoOptions::SqlInfo::FLIGHT_SQL_SERVER_SUBSTRAIT, SqlInfoResult(false)},
{SqlInfoOptions::SqlInfo::FLIGHT_SQL_SERVER_CANCEL, SqlInfoResult(false)},
```

---

### C07. SQLite 后端 SQL 注入

**文件：** `src/sqlite/sqlite_server.cc:57-68`
**置信度：** 85%

SQLite 后端在查询构造中使用字符串拼接而非参数化查询，存在 SQL 注入风险。（注：DuckDB 后端的 `GetTables` 等方法已使用参数化查询 `$1, $2...`，此问题仅影响 SQLite 后端。）

**影响：** 如果部署使用 SQLite 后端，恶意用户可通过 metadata 查询参数注入任意 SQL。

**修复方案：** 将 SQLite 后端的查询构造改为参数化查询。

---

### C08. 单用户认证 — 无授权模型

**文件：** `src/library/flight_sql_security.cpp:159`
**置信度：** 95%

```cpp
if ((username == username_) && (password == password_)) {
    *middleware = std::make_shared<HeaderAuthServerMiddleware>(username, secret_key_);
}
```

服务器仅支持一组用户名/密码，认证后拥有完全权限，无 RBAC（基于角色的访问控制）。`BearerAuthServerMiddleware` 不包含任何用户身份或权限检查。同时存在：
- 时序侧信道（`==` 比较会短路，可通过时序差异逐字节猜测密码）
- 无暴力破解保护（无速率限制、无失败计数、无锁定机制）

**影响：** 生产环境中任何已认证用户可执行任意 SQL（包括 DROP、DELETE、系统命令）。密码可被暴力破解。

**修复方案：**
1. 使用常量时间比较函数替代 `==`
2. 添加失败次数限制和速率限制
3. 规划 RBAC 实现（至少区分只读/读写角色）

---

## 三、HIGH 问题（强烈建议修复）

### H01. TIME 类型错误映射为 TIMESTAMP(MILLI)

**文件：** `src/duckdb/duckdb_statement.cpp:70-72`

```cpp
case duckdb::LogicalTypeId::TIME:
case duckdb::LogicalTypeId::TIMESTAMP_MS:
    return timestamp(arrow::TimeUnit::MILLI);
```

DuckDB `TIME` 表示时间（如 `14:30:00`），不是时间戳。正确映射为 `time64(TimeUnit::MICRO)`。

**修复：** 分离 case 分支：
```cpp
case duckdb::LogicalTypeId::TIME:
    return time64(arrow::TimeUnit::MICRO);
case duckdb::LogicalTypeId::TIMESTAMP_MS:
    return timestamp(arrow::TimeUnit::MILLI);
```

---

### H02. UUID/LIST/STRUCT/MAP/ENUM 映射为 null()

**文件：** `src/duckdb/duckdb_statement.cpp:100-109`

这些常用 DuckDB 类型在参数 schema 中被映射为 `null()` 类型，导致客户端无法正确绑定这些类型的参数。

**修复：** 添加正确映射（UUID → `utf8()` 或 `fixed_size_binary(16)`，LIST/STRUCT/MAP 递归映射子类型，ENUM → `dictionary`）。

---

### H03. ArrowSchema 内存泄漏

**文件：** `src/duckdb/duckdb_statement.cpp:157-180`

`FetchResult()` 中 `ToArrowSchema` 分配了 `ArrowSchema`，但当 `data_chunk` 为 null 时，`ImportRecordBatch` 不会被调用，schema 的 release 回调永远不会被触发。每次查询结束时（最后一次 fetch 返回 null）都会泄漏。

**修复：** 在 `data_chunk == nullptr` 时手动调用 `res_schema.release(&res_schema)`。

---

### H04. Detached timeout 线程无生命周期管理

**文件：** `src/duckdb/duckdb_server.cpp:513-526, 693-705`

每个启用超时的查询都会 spawn 一个 detached thread。高并发下可能积累大量线程，服务器关闭时 detached 线程可能访问已销毁的 DuckDB 连接（use-after-free）。

**修复：** 改用线程池或单一 watchdog 线程 + 优先级队列。

---

### H05. DBConfig 参数被完全忽略

**文件：** `src/duckdb/duckdb_server.cpp:934-952`

`Create()` 接受 `const duckdb::DBConfig &config` 参数，但内部创建了新的 `duckdb::DBConfig db_config`，传入的配置被丢弃。调用方在 `flight_sql_library.cpp:181` 传递的配置无效。

**修复：** 使用传入的 config 参数，或将其从签名中移除。

---

### H06. JWT 过期时间 24 小时且无撤销机制

**文件：** `src/library/flight_sql_security.cpp:13`

```cpp
const int kJWTExpiration = 24 * 3600;  // 24 小时
```

过长的 JWT 有效期意味着泄露的 token 可被使用整整一天。无 token 撤销列表。

**修复：** 缩短至 15-60 分钟，实现 refresh token 机制和撤销列表。

---

### H07. Prepared Statement / Transaction 无上限无清理

**文件：** `src/duckdb/duckdb_server.cpp:386-387`

`prepared_statements_` 和 `open_transactions_` 两个 map 无大小限制、无过期清理、无析构时回收。客户端断开而不显式关闭 prepared statement 或提交/回滚事务时，资源永久泄漏。

**修复：** 添加 TTL 清理机制和最大数量限制。在 `~Impl()` 中回滚所有打开的事务。

---

### H08. 错误信息泄露内部 SQL 查询

**文件：** `src/duckdb/duckdb_statement.cpp:118-121, 135-138`

```cpp
std::string err_msg = "Can't prepare statement: '" + sql + "' - Error: " + stmt->error.Message();
```

服务端生成的内部 SQL（metadata 查询、系统查询）在错误时会被完整返回给客户端，泄露内部实现细节。

**修复：** 服务端内部查询的错误只记录日志，向客户端返回通用错误消息。

---

### H09. Docker VIRTUAL_ENV 未定义

**文件：** `Dockerfile:59`, `Dockerfile.ci:55`

```dockerfile
ENV PATH="${VIRTUAL_ENV}/bin:${PATH}"   # VIRTUAL_ENV 从未定义！
```

`VIRTUAL_ENV` 在 Dockerfile 中从未通过 `ENV` 设置，展开为空字符串，Python venv 的 bin 目录不在 PATH 中。

**修复：**
```dockerfile
ENV VIRTUAL_ENV=${APP_DIR}/venv
ENV PATH="${VIRTUAL_ENV}/bin:${PATH}"
```

---

### H10. Docker HEALTHCHECK 使用未定义环境变量

**文件：** `Dockerfile:121`, `Dockerfile-slim.ci:71`, `Dockerfile-stage:113`

`HEALTHCHECK` 中使用 `${FLIGHT_PASSWORD}` 但未在 Dockerfile 中设置默认值，容器未传入此变量时健康检查永远失败。

**修复：** 添加默认值或改用独立的健康检查脚本。

---

### H11. 第三方依赖无 SHA256 校验

**文件：** `third_party/*.txt.in`

Arrow、DuckDB、JWT-CPP 使用 Git tag（可被篡改），SQLite 使用 URL 下载无 hash 校验。

**修复：** 改用 commit hash 固定版本，SQLite 添加 `URL_HASH SHA256=...`。

---

### H12. CI 使用 `@master` 分支的第三方 GitHub Action

**文件：** `.github/workflows/build-docker-images.yml`

`Noelware/docker-manifest-action@master` 使用 master 分支，上游任何推送都会自动在 CI 中执行。

**修复：** 固定到 commit hash。

---

## 四、MEDIUM 问题（推荐修复）

| 编号 | 问题 | 文件 |
|------|------|------|
| M01 | INTERVAL 映射为 `duration(MICRO)` 而非 `month_day_nano_interval` | `duckdb_statement.cpp:79-80` |
| M02 | NULL 排序报告为 `SORTED_AT_START`，DuckDB 默认是 `SORTED_HIGH` | `duckdb_sql_info.cpp:58-60` |
| M03 | `SQL_DDL_SCHEMA` 报告 false，但 DuckDB 支持 CREATE SCHEMA | `duckdb_sql_info.cpp:44-47` |
| M04 | Arrow 版本报告 `"8.0.0-SNAPSHOT"`，实际用 v23.0.0 | `duckdb_sql_info.cpp:35-36` |
| M05 | Server name 报告为字面量 `"db_name"`，version 报告为 `"duckdb"` | `duckdb_sql_info.cpp:31-34` |
| M06 | `GetTables` 含 schema 时只返回第一个 batch，大量表时丢数据 | `duckdb_tables_schema_batch_reader.cpp:40-106` |
| M07 | `extern "C"` 包裹 C++ 类型（`std::string` 等） | `flight_sql_library.h:46-65` |
| M08 | `configure_file` 写入源码树而非构建目录 | `CMakeLists.txt:33-36` |
| M09 | `/usr/local` 被 chown 给 app_user，破坏最小权限原则 | 所有 Dockerfile |
| M10 | DuckDB 版本在 6 个位置硬编码（Dockerfile ×4、versions.env、CMake） | 多文件 |
| M11 | 启动脚本变量未加引号，路径含空格时会失败 | `scripts/start_flight_sql.sh:59` |
| M12 | `build.sh` 默认指向内部私有 registry `192.168.0.216:8080` | `scripts/build.sh:16-17` |
| M13 | Git tag 不存在时（浅克隆）版本号为空 | `CMakeLists.txt:15-27` |
| M14 | 无 gRPC 连接数/并发限制 | `flight_sql_library.cpp:128-145` |
| M15 | DuckDB 扩展自动从网络下载（供应链风险） | `flight_sql_library.cpp:189-195` |
| M16 | `Dockerfile.ci` 无 HEALTHCHECK | `Dockerfile.ci` |

---

## 五、测试盲区分析 — 为什么这些问题没被发现

现有测试套件包含 24 个测试文件、覆盖了基础查询、类型映射、并发、事务、DML 安全等多个维度，但以下结构性原因导致 CRITICAL 问题全部漏过：

### 5.1 断言粒度不足（C01）

**问题：** SQL 关键字列表是单字符串而非数组
**现有测试：** `test_metadata.py:test_get_sql_info`

```python
def test_get_sql_info(conn):
    info = conn.adbc_get_info()
    assert len(info) > 0   # ← 只检查"有数据返回"，不检查内容
```

断言 `len(info) > 0` 对于返回单个拼接字符串的 vector 同样为 true。如果测试检查了 `len(keywords) > 100` 或 `"SELECT" in keywords`，就能立即发现。

**教训：** metadata 测试应验证返回值的结构和内容，而非仅验证"有值"。

---

### 5.2 类型覆盖盲点 + 双路径问题（C02）

**问题：** decimal128 参数顺序颠倒
**现有测试：** `test_param_schema.py` 测试了 INTEGER、BIGINT、VARCHAR、BOOLEAN、DOUBLE、UBIGINT —— **没有 DECIMAL**

同时存在一个更深层的问题：**有 bug 的代码路径和测试覆盖的代码路径不同**。

```
数据查询路径（测试覆盖 ✓）：
  DoGetStatement → DuckDB Arrow 导出 → ArrowConverter::ToArrowSchema（正确）

参数 schema 路径（测试未覆盖 ✗）：
  CreatePreparedStatement → GetDataTypeFromDuckDbType（有 bug）→ 参数 schema
```

`test_type_mapping.py:test_decimal_type` 验证了 `123.45::DECIMAL(18,2)` 的数据值正确性，但这走的是 DuckDB 原生 Arrow 导出路径，**完全不经过** `GetDataTypeFromDuckDbType` 函数。

**教训：** 当同一类型的处理存在多条代码路径时，每条路径都需要独立的测试。

---

### 5.3 客户端 API 掩盖服务端协议缺陷（C04）

**问题：** bind_parameters 从不清除
**现有测试：** `test_prepared_statements.py:test_prepared_reexecute_different_params`

```python
def test_prepared_reexecute_different_params(conn):
    cur1 = conn.cursor()
    cur1.execute("SELECT ... WHERE n_nationkey = ?", parameters=[1])
    cur1.close()

    cur2 = conn.cursor()         # ← 新 cursor = 新 prepared statement handle
    cur2.execute("SELECT ... WHERE n_nationkey = ?", parameters=[2])
```

ADBC Python 驱动对每个新 cursor 创建全新的 prepared statement handle。服务端每个 handle 对应独立的 `DuckDBStatement`，`bind_parameters` 自然是空的。

**要触发此 bug：** 需要对同一个 handle 连续调用 `DoPut` → `DoGet` → `DoPut` → `DoGet`。但 ADBC 高层 API 不暴露 handle 复用接口。

**教训：** 通过高层客户端 API 进行的黑盒测试可能永远无法覆盖底层协议的特定调用序列。需要针对 Flight SQL 协议层的测试（使用低层 `pyarrow.flight` API）。

---

### 5.4 测试隔离度太高（C05）

**问题：** Prepared statement 并发竞态
**现有测试：** `test_concurrent.py:test_concurrent_prepared_statements`

```python
def worker(i):
    conn = create_connection()       # ← 每个线程独立连接
    cur = conn.cursor()              # ← 每个线程独立 handle
    cur.execute("SELECT ... WHERE n_nationkey = ?", parameters=[i % 25])
```

每个线程创建独立连接和 cursor，从未共享同一个 prepared statement handle。竞态条件只在两个线程同时操作同一个 handle 时触发。

**教训：** 并发测试需要包含**共享资源争用**场景，而非仅测试独立操作的并行性。

---

### 5.5 仅测试 happy path（C03）

**问题：** ExecuteUpdate 空指针解引用
**现有测试：** 所有 DML 测试（INSERT/UPDATE/DELETE）都在常规场景下执行

DuckDB 对标准 DML 语句（INSERT/UPDATE/DELETE）实际上返回一个包含受影响行数的 DataChunk（不是 null）。空指针仅在以下边缘情况下触发：
- DDL 语句通过 ExecuteUpdate 路径
- 查询被 `Interrupt()` 中断后
- 某些返回空结果的特殊操作

测试中的 DDL 操作（`CREATE TABLE`/`DROP TABLE`）通过 `execute_dml` helper 执行，此 helper 使用 `DoPutCommandStatementUpdate` 路径，恰好在当前 DuckDB 版本下不触发 null 返回。

**教训：** 需要针对边缘输入和异常状态的防御性测试，包括空结果集、中断后的状态、DDL 通过不同路径执行等。

---

### 5.6 缺乏协议合规性测试（C06）

**问题：** 虚假 Substrait/Cancel 能力声明
**现有测试：** 无

整个测试套件没有任何测试验证 `GetSqlInfo` 返回的能力声明与服务端实际实现的一致性。这类"声明 vs 实现"的一致性检查属于协议合规测试范畴，完全缺失。

**教训：** 需要添加协议合规测试 — 对于每个声明为 `true` 的能力，验证对应的 API 调用确实可以成功执行。

---

### 5.7 测试盲区总结

| 根因类型 | 涉及问题 | 说明 |
|----------|----------|------|
| 断言太弱 | C01 | 只检查"有数据"，不检查数据正确性 |
| 类型覆盖遗漏 | C02 | 6 种类型有测试，漏了 DECIMAL |
| 代码路径覆盖不全 | C02 | 两条路径（数据传输 vs 参数 schema），只测了正确的那条 |
| 客户端 API 掩盖 | C04 | 高层 API 每次创建新 handle，永远不复用 |
| 隔离度过高 | C05 | 并发测试中每个线程完全独立，不共享资源 |
| 仅 happy path | C03 | 常规 DML 不触发空返回，边缘场景未覆盖 |
| 测试类型缺失 | C06 | 无协议合规性测试 |

---

## 六、整改优先级建议

### P0 — 立即修复（阻塞生产部署）

1. **C01** SQL 关键字逗号 — 简单文本修改，影响所有客户端
2. **C02** decimal128 参数顺序 — 单行修改
3. **C03** ExecuteUpdate 空指针 — 4 行修改
4. **C04** bind_parameters 清除 — 1 行修改
5. **C06** 虚假能力声明 — 2 行修改（`true` → `false`）

### P1 — 尽快修复

6. **H01** TIME 类型映射
7. **H03** ArrowSchema 内存泄漏
8. **H09** Docker VIRTUAL_ENV
9. **H10** Docker HEALTHCHECK
10. **C05** Prepared statement 并发安全（需要架构决策）
11. **C08** 认证安全加固（常量时间比较 + 速率限制）

### P2 — 计划修复

12. 其余 HIGH/MEDIUM 问题
13. 补充测试覆盖（参见第五节）

---

## 七、积极方面

- DuckDB Arrow C Data Interface 集成正确，零拷贝数据传输性能好
- 参数化查询在 DuckDB 后端全面使用（`$1, $2...`），防止 SQL 注入
- 事务支持完整（BEGIN/COMMIT/ROLLBACK），连接隔离设计合理
- TLS/mTLS 支持完善，证书生成脚本可用
- Bearer token 认证竞态条件（`isValid_` 共享标志）已在此分支中修复
- 查询超时使用 DuckDB Interrupt API + 可取消的 watchdog，设计合理
- 类型映射覆盖了大部分常用类型（整数、浮点、字符串、日期、时间戳）
- 直接查询回退机制（Prepare 失败时 fallback 到 Query()）处理了 PIVOT 等复杂语句
- 测试套件规模可观（24 个文件），覆盖了基础功能、并发、事务、安全等维度
