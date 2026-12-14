# 生产部署与迁移手册 · 运维与 DBA 内部版

适用发行版 `v2.0.1-rust-v2.0.0`，服务端基线 `79935de7`。迁移工具、演练及本手册须取自同一加固提交。原始发行包不包含本次更新的迁移工具。所有命令使用 Bash，变量由环境或凭据管理器注入。命令中的尖括号表示必须替换的值。第 6 章区分实测范围与部署参考。

## 1　拓扑与选型

客户端经四层入口到两台及以上无状态副本。Rust 服务通过公开接口驱动 DuckDB。数据保存在对象存储，视图、依赖、注释、发布回执与修订记录保存在共享目录。每台副本重建本地内存视图并拉取后续修订。副本间不共享本地数据库文件、事务和临时目录。

|形态|入口与副本|变更单位|适用条件|
|---|---|---|---|
|Linux + systemd|不同主机各一个服务，前置四层代理|逐台摘流、换包、重启、加回|已有主机运维、独立磁盘和服务用户|
|Docker / Compose|两个独立容器，经 Nginx stream 亲和转发|按服务逐一重建|已有容器环境，跨主机容灾另配外部入口|
|Kubernetes + Helm|两个以上 Pod，服务入口配置连接亲和|滚动发布并检查每个 Pod|已有集群治理、密钥和资源调度体系|

|接口|默认值|访问者与隔离|
|---|---|---|
|Flight SQL 数据面|TCP 31337|客户端与迁移主机。生产启用 TLS 或可信加密入口|
|探活与监控|TCP 8080|只开放 `/healthz`、`/ready`、`/metrics` 给探针与采集器|
|管理面|ADMIN_PORT=0 复用 8080|路径 `/admin/v1/` 只给发布系统。推荐单独绑定管理 IP 和独立端口，禁止与前两端口重合|
|目录与对象存储出站|由连接串和端点指定|仅副本、DBA、核验机按需放行。禁止客户端直写目录|

每个会话的 Prepare、执行、取数及事务交给同一副本。四层连接断开后旧句柄作废，客户端重新建连并准备语句。不要把轮询分发每次 RPC 的代理放在此链路中。

## 2　离线包与目录准备

### 2.1　上线前检查

核对 Linux amd64、时钟、DNS、证书链、目录租户、对象读权限、磁盘配额和回退窗口。准备独立的发布账号、普通账号、目录服务账号和只读对账账号。停写前备份旧库及其日志、对象清单和目标目录，另机验证恢复。先对照可信发布清单，再在发行目录执行以下校验。

```bash
set -euo pipefail
umask 077
cd "$RELEASE_DIR"
sha256sum -c SHA256SUMS.txt
mkdir -p "$INSTALL_ROOT"
tar -xzf "$STANDALONE_ARCHIVE" -C "$INSTALL_ROOT"
docker load -i "$CONTAINER_ARCHIVE"
docker image inspect "$FLIGHT_IMAGE" --format '{{.Id}}'
```

裸机只执行解包分支，容器只执行导入分支。镜像按发行标签与摘要双重核对。将同版本扩展目录随服务安装，关闭自动下载。迁移机另备加固仓库、Python 3、`adbc-driver-flightsql`、`pyarrow` 和 `PyMySQL`。离线文件读取还需要与源匹配的 `duckdb` Python 包。所有 JSON、清单、对象地址、连接串和原始日志限运维账号访问。

### 2.2　新库

DBA 在 OceanBase 4.2.5 MySQL 租户或 MySQL 8 创建专库并指定 `CHARACTER SET utf8mb4 COLLATE utf8mb4_bin`。在仓库根执行，连接配置文件权限 0600。服务账号按目录操作授予必要 SELECT、INSERT、UPDATE、DELETE，对账账号只授予 SELECT。确保可读本库元数据和 SHOW CREATE TABLE。

```bash
mysql --defaults-extra-file="$DBA_CNF" "$CATALOG_DB" < rust-poc/migrations/catalog_v2_schema.sql
```

仅 OceanBase 追加以下语句并确认结果含 ORDER。MySQL 8 跳过此步。

```sql
ALTER TABLE engine_catalog_rev_alloc AUTO_INCREMENT_MODE = 'ORDER';
SHOW CREATE TABLE engine_catalog_rev_alloc;
```

### 2.3　已有目录升级

1. 停止发布、后台任务、人工 DDL 和所有旧写者，排空连接。保存全库快照、对象列表、最高修订和各表建表语句。在隔离副本先复演。
2. 按迁移 SQL 文件顶部注释核对 `information_schema.COLUMNS`，只给缺列的库添加 `publish_gen`、`definition_digest`、`manifest_digest`、`allowed_manifest_uris`。执行完整建表脚本补回执和分配表。已有表不会被 IF NOT EXISTS 自动升级。
3. 排除尾空格和仅 ASCII 大小写不同的重名，确认视图名、列名、规范键与回执字段使用二进制排序规则，必要时在停写窗口执行下列转换。检查完整唯一索引 `uk_views_canonical_key` 及回执主键。OceanBase 设置 ORDER。
4. 旧库仅在受控维护窗口允许一个 `CATALOG_SCHEMA_MODE=auto` 实例补键、规范摘要及分配水位。禁止直接散列历史 SQL 文本代填。水位必须覆盖旧序列和删除记录，仅调自增起点不足。关闭维护实例，执行核查后所有实例改回 `verify-only`。新库和本次演练全程使用后者。

```sql
ALTER TABLE engine_catalog_views CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
ALTER TABLE engine_catalog_column_comments CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
SHOW INDEX FROM engine_catalog_views;
SHOW INDEX FROM engine_catalog_publish_receipts;
SELECT COUNT(*) FROM engine_catalog_views
 WHERE deleted=0 AND (canonical_key IS NULL OR definition_digest IS NULL);
SELECT COALESCE(MAX(rev),0) AS allocated,
       (SELECT COALESCE(MAX(revision),0) FROM engine_catalog_views) AS required_rev
 FROM engine_catalog_rev_alloc;
```

空键或空摘要计数必须为 0，allocated 不低于 required_rev。预留转换期间的重建空间，保留发布回执至少 90 天。

## 3　部署步骤与容量

### 3.1　裸机

创建无登录权限的 flight 用户和组。将二进制安装到系统 PATH，配置文件放到 systemd 的 `%E/flight-sql-server.env`，由 root 持有。下列变量对应系统可执行目录、系统配置目录、单元目录和专有临时目录。配置文件填写最终绝对路径，避免依赖 shell 展开。

```bash
install -m 0755 "$INSTALL_ROOT/bin/flight_sql_server" "$BIN_DIR/"
install -d -o flight -g flight -m 0700 "$SPILL_DIR"
install -m 0600 "$SERVICE_ENV" "$SYSTEM_CONFIG_DIR/flight-sql-server.env"
install -m 0644 rust-poc/deploy/standalone/flight-sql-server.service "$UNIT_DIR/"
systemctl daemon-reload
systemctl enable --now flight-sql-server
systemctl status flight-sql-server
journalctl -u flight-sql-server -n 100
curl -fsS "$HEALTH_URL/ready"
```

设置 `DUCKDB_EXTENSION_DIR` 和 `DUCKDB_TEMP_DIRECTORY`，服务用户可读扩展、证书并独占可写临时目录。单元启用 PrivateTmp，默认 MemoryMax=6G、TimeoutStopSec=40。逐主机重复，探活和只读验证均通过后加入四层后端。回退时摘流，恢复先前二进制、扩展和环境文件再重启。

### 3.2　Docker 与 Compose

在每台 Docker 主机预置只读配置、独享溢写目录和固定版本镜像。单容器模式按以下模板启动两个实例，每个实例分别设置名称、主机端口和目录。管理路径通过隔离管理网络访问。

```bash
docker run -d --name "$INSTANCE" --network "$SERVICE_NETWORK" --memory "$LIMIT" \
  --env-file "$SERVICE_ENV" -v "$SPILL_DIR:$SPILL_TARGET" -v "$CONFIG_DIR:$CONFIG_TARGET:ro" \
  -p "$BIND_ADDRESS:$PUBLISHED_PORT:31337" "$FLIGHT_IMAGE" -D ""
docker exec "$INSTANCE" curl -fsS http://127.0.0.1:8080/ready
```

Compose 配置 `FLIGHT_IMAGE`、`NGINX_IMAGE`、凭据、绑定地址和发布端口，检查相邻 `nginx-stream.conf` 的源地址一致性哈希。NAT 集中时评估热点。示例默认仅本机发布，双副本各自使用独立卷。没有映射到 Compose 模板的变量须在覆盖文件显式传入。以下命令从仓库根执行。

```bash
dc=(docker compose --env-file "$COMPOSE_ENV" -f rust-poc/deploy/docker-compose/docker-compose.yml --profile lb)
"${dc[@]}" config --quiet
"${dc[@]}" up -d
"${dc[@]}" ps
for svc in flight-a flight-b; do
  "${dc[@]}" exec -T "$svc" curl -fsS http://127.0.0.1:8080/ready
done
```

切换配置时先摘流，按服务依次执行 `up -d --no-deps --force-recreate`。确认代理已解析新地址，必要时重载。回退使用原环境文件和镜像逐台重建。

### 3.3　Kubernetes

预先创建命名空间与 Secret，按模板检查 `FLIGHT_PASSWORD`、`SECRET_KEY`、`ADMIN_PASSWORD`、`CATALOG_MYSQL_URL` 和对象存储密钥。配置 `replicaCount`、`image.repository`、`image.tag`、`secrets.existingSecret`、`config.username`、`config.adminUsername`、`config.adminRestrictToManagedActions`、`config.sandboxAllowedDirectories`、`catalog.schemaMode` 和资源限制。明确覆盖默认标签，启用反亲和、网络策略和可用性保护，按需以覆盖模板补足。不要把管理端口放入业务 Ingress。

```bash
chart=rust-poc/helm/flight-sql-server
helm lint "$chart" -f "$VALUES"
helm template "$RELEASE" "$chart" -n "$NS" -f "$VALUES" > "$EVIDENCE/rendered.yaml"
helm upgrade --install "$RELEASE" "$chart" -n "$NS" -f "$VALUES" --atomic --wait
kubectl -n "$NS" rollout status deployment/"$DEPLOYMENT"
kubectl -n "$NS" get pods -o wide
helm -n "$NS" history "$RELEASE"
```

对每个 Pod 直连检查探针、目录水位和业务查询，确认不会把跨请求句柄发往其他 Pod。必要时执行 `helm -n "$NS" rollback "$RELEASE" "$REVISION" --wait`。应用回滚不会逆转目录或对象变更。

### 3.4　服务端环境变量索引

以 `rust-poc/src/config.rs` 为准。下表覆盖服务端参数，括号为程序默认或单位。部署模板可以覆盖默认值，发布前逐项核对最终渲染结果。

|类别|变量与取值说明|
|---|---|
|监听|FLIGHT_HOSTNAME（0.0.0.0）、FLIGHT_PORT（31337）、HEALTH_PORT（8080）、ADMIN_HOSTNAME（空则随数据面）、ADMIN_PORT（0）|
|身份|FLIGHT_USERNAME、FLIGHT_PASSWORD、ADMIN_USERNAME、ADMIN_PASSWORD 分别注入。用户名非空、不含冒号，管理员与普通账号不同名、不同密码。ADMIN_RESTRICT_TO_MANAGED_ACTIONS（false）仅迁移期间保持关闭|
|签名|SECRET_KEY 各副本一致。轮换使用 SECRET_KEY_PREVIOUS、SECRET_KEY_PREVIOUS_EXPIRES_AT（未来 Unix 秒，最长 30 天），过期移除。JWT_TTL_SECS（86400）|
|模式|RUN_MODE（standalone，生产显式 multi-instance）、DATABASE_FILENAME（生产留空）、DEFAULT_CATALOG（空）、READONLY（false）。受限读账号与服务全局只读开关分别管理|
|目录|CATALOG_MYSQL_URL（mysql URI，用户名中的 @ 编码为 %40）、CATALOG_SCHEMA_MODE（程序默认 auto，生产显式 verify-only）、CATALOG_POOL_MIN_CONNECTIONS（1）、CATALOG_POOL_MAX_CONNECTIONS（6，上限 128）|
|同步|CATALOG_SYNC_INTERVAL_MS（1000，最低 100）、CATALOG_SYNC_INTERVAL（旧秒级参数，非零优先）、CRITICAL_VIEWS（逗号分隔，按业务填）|
|资源|CONNECTION_POOL_SIZE（16）、QUERY_CONCURRENCY_LIMIT（16）、MAX_EXEC_MEMORY_BYTES（268435456）、DUCKDB_MEMORY_LIMIT、DUCKDB_THREADS（后两项显式核定）|
|磁盘与扩展|DUCKDB_TEMP_DIRECTORY（每副本独享）、DUCKDB_MAX_TEMP_SIZE（20GB）、DUCKDB_EXTENSION_DIR（离线包同版本目录）、DUCKDB_AUTOINSTALL（false）、DUCKDB_TIMEZONE（Asia/Shanghai）|
|策略|DUCKDB_SANDBOX 显式 true，SANDBOX_ALLOWED_DIRECTORIES 使用逗号分隔的最小目录前缀，避免整个协议范围。INIT_SQL_COMMANDS、INIT_SQL_COMMANDS_FILE 用于经审核的初始化语句，先在隔离环境验证宏兼容性|
|对象存储|S3_ENDPOINT（主机及可选端口）、S3_ACCESS_KEY、S3_SECRET_KEY、S3_REGION（us-east-1）、S3_URL_STYLE（path 或 vhost）、S3_USE_SSL（true）、S3_CA_CERT_PATH（私有 CA 的可读文件）|
|超时，秒|QUERY_TIMEOUT（0，生产建议设有限值）、COPY_TIMEOUT（660）、PREPARE_TIMEOUT_SECS（30）、METADATA_TIMEOUT_SECS（60）|
|会话有效期，秒|TRANSACTION_TTL_SECONDS（30）、PREPARED_STATEMENT_TTL_SECONDS（1800），由 Flight 服务直接读取|
|连接与退出，秒|MAX_CONNECTION_AGE_SECS（300）、MAX_INSTANCE_LIFETIME_SECS（0）、PRESTOP_GRACE_SECS（2）、GRACEFUL_SHUTDOWN_TIMEOUT（25）|
|日志|LOG_LEVEL（info）、LOG_FORMAT（text，可选 json）、PRINT_QUERIES（false）。限制查询原文与凭据进入日志|

容量按压测峰值校准，以下为预算公式。

- 目录连接预算 ≥ 滚动期间最大副本数 × CATALOG_POOL_MAX_CONNECTIONS + DBA、监控、迁移连接余量。最小池不超过最大池。
- 每副本内存上限 ≥ DUCKDB_MEMORY_LIMIT + 并发执行数 × MAX_EXEC_MEMORY_BYTES + 连接、元数据、传输和进程余量。此为保守预算，结合 RSS 与真实大查询调低并发或增配内存。
- 每节点可用临时盘 ≥ 同节点副本数 × DUCKDB_MAX_TEMP_SIZE + 日志、快照和重建空间。资源限制与退出宽限期要覆盖摘流、排空和关闭时间。

上线检查逐项签字。服务非 root、固定版本、跨节点部署、账号分离、凭据轮换、端口隔离、传输加密、目录权限最小化、外部对象只读、关键视图可查、备份可恢复。演练中隔离网络的明文端点不得照搬生产。

## 4　平滑迁移六阶段

### 阶段 1　确定路线、盘点资产并检查阻断项

#### 跨版本注意事项一　以实际内核版本选择读取方式

本次旧版 `1.4.0.3` 镜像内执行 `SELECT version()` 返回 DuckDB `v1.0.0`，目标为 `v2.0.1`。先记录镜像摘要和实查版本，按内核版本匹配扩展。强烈推荐在线 `--source-flight`。网络隔离时由源侧原版本服务导出 JSON，核验来源和摘要后转运。仅在旧服务已干净停止、日志已合并并留有只读快照时，用匹配源版本的工具尝试 `--source-db`。不要直接打开写入中的 `.db`。新版能够枚举某份旧库的目录，也不能据此推断其他版本的文件、日志或外部对象都能读取。

以下示例在加固仓库根运行。关闭命令回显，使用短时凭据和受控迁移主机，避免密码出现在历史或可被其他用户读取的进程参数中。TLS 环境使用匹配的加密 URI 和 `--tls-root-certs "$CA_FILE"`。不要跳过校验。保持整个流程的源、目标 URI、目录、对象版本及过滤前缀一致。

```bash
umask 077
mkdir -p "$EVIDENCE"
tool=(python3 scripts/migrate_db_to_catalog.py)
src=(--source-flight "$OLD_URI" --source-user "$OLD_USER" --source-password "$OLD_PASSWORD")
dst=(--target-flight "$NEW_URI" --target-user "$ADMIN_USERNAME" --target-password "$ADMIN_PASSWORD")
own=(--managed-manifest "$EVIDENCE/managed.json")
"${tool[@]}" "${src[@]}" --mode audit --export-json "$EVIDENCE/raw.json" \
  --audit-report-json "$EVIDENCE/audit.json" --allowed-prefix "$APPROVED_PREFIX"
```

多个目录重复传入 `--allowed-prefix`。清单是静态筛查，动态表达式和宏须人工核实。审计返回成功仅代表已采集。核对视图、注释、列类型、文件清单、依赖和作用域。只迁移一个默认目录的 main，附加目录应分开处理。任何未解释的缺失都应暂停。

### 阶段 2　清除阻断项并执行在线全量迁移

物理表不能随内存副本重启恢复。暂停表写入并备份，使用源端具备指定对象写权限的专用连接，按表分配不可覆盖的新路径。以下 SQL 逐条执行，替换名称和 URI。先保存建表语句、索引、注释和依赖，重建后逐项恢复。视图无法替代仍需写入的业务表，先迁走其写入流程。

```sql
COPY (SELECT * FROM "<table>") TO 's3://<bucket>/<unique-key>.parquet' (FORMAT PARQUET);
SELECT COUNT(*) FROM "<table>";
SELECT COUNT(*) FROM read_parquet('s3://<bucket>/<unique-key>.parquet');
SELECT * FROM "<table>" ORDER BY ALL LIMIT 10;
SELECT * FROM read_parquet('s3://<bucket>/<unique-key>.parquet') ORDER BY ALL LIMIT 10;
```

对比列类型、主键集合、行数、关键指标与样本，确认备份可恢复再换名。旧端若不能保持会话事务，不要依赖分次调用的 BEGIN 和 COMMIT。推荐保留改名的原表到验收完成，确认后另行归档。演练的隔离表使用已核对的导出文件重建。

```sql
ALTER TABLE "<table>" RENAME TO "<backup_table>";
CREATE VIEW "<table>" AS SELECT * FROM read_parquet('s3://<bucket>/<unique-key>.parquet');
```

- 非 main 视图迁回 main 并改引用，或另行隔离。禁止通过审计选项强行导入。消除尾随 ASCII 空格、ASCII 大小写冲突和重复列，保留 Unicode 大小写差别。
- 旧端同名 CTE 绑定失败时显式使用 `main."<base>"`。先验证语义，再按依赖顺序重建。将字面量表改为明确读取函数，通配符改为固定文件清单，对齐对象权限与沙箱。核查外部依赖、视图注释和列注释。
- 自定义宏移入经审核的初始化文件，用 INIT_SQL_COMMANDS_FILE 注入并在所有副本验证。审计未发现阻断后重新导出。快照包含待执行 SQL，必须核对来源和签名。

#### 跨版本注意事项二　核对内连接的结合顺序

旧端连续两个 `INNER JOIN` 在目标端回显时，可能给先连接的两表加上分组括号。`scripts/migrate_db_to_catalog.py` 已兼容 `FROM` 左侧无别名内连接链的冗余括号。保留右操作数、子查询、表达式和连接条件的比较。若仍报定义差异，逐项核查原始定义和结果，禁止批量去括号或跳过严格核验。

#### 跨版本注意事项三　明确逻辑列的类型契约

带 JSON 逻辑标记的 Parquet 列在本次 `v1.0.0` 返回 `VARCHAR`，在 `v2.0.1` 返回 `JSON`。先按列序核对源端和目标端的类型，再由业务负责人选择处理方式。

- **保留文本契约**。在源端视图显式列出字段并使用 `CAST(col AS VARCHAR) AS col`，同步更新依赖、注释与快照。无需重写数据文件，复核空值、转义、原始文本及下游结果。
- **接受新类型**。确认驱动、取数接口、比较表达式和下游应用均兼容 `JSON`，履行字段变更审批，在源侧建立与批准契约一致的迁移基准，再严格对账。不能把两种类型直接判等。

本轮为保持原有视图定义，使用 `tests/migration_client.py` 的 `preserve_legacy_types` 在隔离副本上将带标记列按原文本重编码，逐列核对全部行并回读对象校验摘要。该步骤仅作用于演练副本，未覆盖现役对象。它与生产可选的视图层转换是两种不同操作。

#### 补充核查　定点数求平均的末位差异

对 `DECIMAL(18,2)` 金额求 `AVG` 时，两版本返回的 `DOUBLE` 可能相差一个浮点间隔。先按业务分组核对总额、件数和非空件数。若须精确复现本次旧端结果，演练使用 `CAST(sum(premium * 100) AS DOUBLE) / (100 * count(premium))`，先按分汇总，再除以放大一百倍的非空件数。仅对已核准的两位小数字段适用，其他场景需复核精度、溢出、空值和舍入约定。

这项改写只在隔离旧库执行，按原始定义摘要匹配单个视图，恢复原注释，保留原始快照并逐组比较改写前后的值。生产变更须经业务确认后更新源定义和快照。禁止统一替换聚合函数或降低比较精度。

#### 在线全量迁移

DBA 建库后，所有副本设 `CATALOG_SCHEMA_MODE=verify-only`，暂设 `ADMIN_RESTRICT_TO_MANAGED_ACTIONS=false`，只放行迁移机。检查启动审计、就绪探针和空目标库。全量 apply 会替换同名对象，禁止直接覆盖有独立业务资产的库。

```bash
"${tool[@]}" "${src[@]}" --mode audit --export-json "$EVIDENCE/clean.json" \
  --audit-report-json "$EVIDENCE/clean-audit.json" --allowed-prefix "$APPROVED_PREFIX"
(cd "$EVIDENCE" && sha256sum clean.json > clean.sha256)
"${tool[@]}" "${src[@]}" "${dst[@]}" --mode apply --dry-run
"${tool[@]}" "${src[@]}" "${dst[@]}" --mode apply "${own[@]}" --smoke-explain
"${tool[@]}" "${src[@]}" "${dst[@]}" --mode verify --smoke-explain
```

核对失败数、缺失、多余、定义、列类型、两类注释和 EXPLAIN 异常均为 0。dry-run 不执行真实 DDL。清单仅在成功验证后原子发布，妥善备份。

### 阶段 3　隔离区快照中转

离线分支另用独立目标与清单，JSON 不含外部对象数据，须先同步对象并验证摘要。

```bash
(cd "$EVIDENCE" && sha256sum -c clean.sha256)
air=(--source-json "$EVIDENCE/clean.json")
other=(--target-flight "$AIR_URI" --target-user "$ADMIN_USERNAME" --target-password "$ADMIN_PASSWORD")
"${tool[@]}" "${air[@]}" "${other[@]}" --mode apply --managed-manifest "$EVIDENCE/air-owned.json"
"${tool[@]}" "${air[@]}" "${other[@]}" --mode verify
```

### 阶段 4　排他停写与增量收敛

冻结源端 DDL、注释和对象更新，排空发布系统、其他管理员和后台写者，保持排他到最终核验。清单与目标 URI 绑定，使用原文件。增量先预览，批准后才执行，删除必须独立确认。

```bash
delta=("${tool[@]}" "${src[@]}" "${dst[@]}" --mode diff "${own[@]}")
"${delta[@]}" --dry-run
"${delta[@]}"
```

目标多余对象默认保留并导致严格对账非零。需要删除时先逐项核验归属、备份、依赖和允许范围，再在排他窗口单独执行下列步骤。只有审核过的条目可删除。

```bash
"${delta[@]}" --prune-deleted --dry-run
"${delta[@]}" --prune-deleted
"${tool[@]}" "${src[@]}" "${dst[@]}" --mode verify --smoke-explain
```

遇到 `drifted_zero_write` 立即暂停，核对原清单、审计日志、目标现有 SQL 及业务所有人。明确批准接管后才允许缩小 `--view-prefix` 并使用 `--adopt-existing`，它会接管范围内所有相同对象。旧 v2 无哈希项默认跳过。显式 `--prune-list` 是额外授权，不能用来缩小同时提交的清单。遇到 SKIP DRIFTED、SKIP UNMANAGED 或删前变化时保留对象，禁止例行强删。复查到 DROP 存在时间间隔，哈希也无法辨识同 SQL 重建。必须停写，不能把工具当并发锁。

### 阶段 5　锁定稳态与切流

逐台摘流重启，设置 `ADMIN_RESTRICT_TO_MANAGED_ACTIONS=true`、`CATALOG_SCHEMA_MODE=verify-only`。每台检查 `/ready` 返回 200，启动审计无 DDL、无 GET_LOCK。用有效管理员账号握手后尝试普通 SELECT 和隔离探针对象 DDL，两者均应返回 PERMISSION_DENIED。以已批准的发布单调用 `POST /admin/v1/publish-view`，核对提交修订和回执。探针对象须纳入对账两端或在独立验收库测试。

此时不再依靠管理员执行目录 SQL。保留源连接，目录 URL 使用只读账号，读端列出每个直达副本的地址。先复核锁定前最后一次严格 verify，再执行以下稳态检查。N 至少取本次迁移的全部视图数即可全覆盖。

```bash
"${tool[@]}" "${src[@]}" --mode verify \
  --verify-catalog-mysql-url "$CATALOG_RO_URL" \
  --verify-reader-flights "$READER_URIS" --reader-user "$FLIGHT_USERNAME" \
  --reader-password "$FLIGHT_PASSWORD" --sample-compare "$N"
```

- 对照源端逐项验证共享目录的活动视图、SQL、视图和列注释，检查规范键、定义摘要、水位和 OceanBase 顺序分配。摘要非空检查不替代定义内容对照。
- 普通账号直连各副本，检查每个视图的 LIMIT 0、列序及类型。抽样按视图名排序，执行 COUNT 和全列排序后前 10 行，空值置后。计数与样本不能证明全表逐行相等。冻结底层数据，对非确定函数、浮点聚合、时区或不支持排序的类型逐项复查，有疑点暂停切流。
- 保留证据并按内部用户、小流量、全量逐批放量。每批核对错误率、关键业务指标和目录修订。排空旧连接，重建 FSQ6 句柄。源端保留只读待命，回退窗口内记录所有新增发布及对象变化。

### 阶段 6　回退

出现数据差异、核心视图不可查、持续未就绪、权限边界异常或无法收敛时，值班负责人停止放量和全部写者。保全目标库快照、发布回执、对象版本、变更清单及日志。若切换后已有新写入，先由 DBA 对照水位并逐项补偿，未确认前保持只读。

1. 在旧端用保留的同版本服务、原库和已核对的对象版本恢复。核实本地库完整、列注释、依赖、行数和关键样本。
2. 先在旧端直连验证，再恢复四层入口，排空新连接。客户端重建会话、预编译句柄和事务，禁止跨版本复用票据或盲重放非幂等请求。
3. 确认业务读写路径和差异清单后审批解冻。保留目标新增列、回执和目录，不逆向覆盖旧库。再次上线必须重新审计、增量和对账。

## 5　值守与排障

```bash
curl -fsS "$HEALTH_URL/healthz"
curl -fsS "$HEALTH_URL/ready"
curl -fsS "$HEALTH_URL/metrics" > "$EVIDENCE/metrics.txt"
```

存活只反映进程响应。就绪还依赖初始化、关键视图和摘流状态。按副本观察，以下为建议初始阈值，按站点基线调整。

|信号|处理|
|---|---|
|连续 3 次 /ready 非 200 或 flight_sql_catalog_broken_views_count 大于 0|立即摘流并比对关键视图和初始同步日志|
|flight_sql_catalog_version 在新发布后落后超过 3 个同步周期，或 flight_sql_catalog_sync_errors_total 连续增长|检查目录连接、权限和修订分配，合看 flight_sql_catalog_sync_lag_seconds|
|flight_sql_pool_active_connections / flight_sql_pool_size 超过 85% 持续 5 分钟|定位长事务、未关闭结果集和池等待|
|flight_sql_query_timeouts_total、flight_sql_query_gate_rejections_total 持续上升，溢写盘超过 80%|限流，检查查询并发、单请求内存和临时盘，保留故障样本|

|现象|优先核查与处置|
|---|---|
|CATALOG_VIEW_NOT_READY|比对目标修订、当前副本水位及依赖，等待同步并有限重试，超时摘流|
|CATALOG_VIEW_PROOF_MISMATCH|核对请求携带的定义和清单摘要，重新读取有效发布结果，禁止移除证明后放行|
|CONFLICT|查原请求回执和当前修订、业务代际，按新状态重新决策|
|COMMITTED_LOCAL_APPLY_FAILED|目录可能已经提交，先查回执和副本状态，隔离故障副本，禁止盲重发|
|verify-only 拒启|查排序规则、必需列、完整索引、缺失摘要、分配表模式及水位。回到 DBA 停写流程|
|RESOURCE_EXHAUSTED|区分连接池、并发门限、内存和落盘限制，先降并发、缩小结果，再评估扩容|
|对象访问或 TLS 失败|核对端点、区域、路径风格、时钟、最小前缀及 CA 文件挂载。证书主机名必须匹配，禁止临时关闭校验|
|同名 CTE 绑定异常|在源端检查版本和局部作用域，必要时给真实底层视图加 main 限定，复查依赖及实际返回值|

每日核查失败发布、目录版本、凭据到期和备份。定期演练独立恢复，归档快照、脚本版本、清单及日志摘要，按审批策略处置超期副本。

## 6　251 隔离迁移实测

**2026 年 12 月 14 日，六阶段全部通过。** 同一轮从空目标开始，完成在线全量、隔离中转、增量、稳态对账和独立回退。主流程共 1,787.83 秒，含启动前准备 3.33 秒。下表按相邻阶段起点计时，末阶段计到清理及现场复查完成。阶段内单项耗时均含在本阶段内。

|阶段|用时（秒）|验收结果|
|---|---:|---|
|1　资产与阻断|119.44|装入 553 个业务视图、544 条视图注释和 2,304 条列注释。加入边界集后为 567 个视图、545 条视图注释和 2,306 条列注释。识别本地表、非 main、通配符和字面量。非 main 导入退出 2，目标视图和修订分配表仍为空|
|2　转换与在线迁移|508.56|本地表 3 行与导出文件、同名视图结果一致。写入 567 个视图和 2,851 条注释耗时 297.21 秒，失败 0。含校验的 apply 为 400.31 秒，独立 verify 为 103.50 秒。两次 EXPLAIN 均为 567/567，定义、列结构和两类注释均无差异|
|3　隔离中转|293.36|独立库从 JSON 快照导入同一批 567 个视图及 2,851 条注释。apply 283.49 秒，verify 0.99 秒，差异 0。旧端裸名同名 CTE 报循环引用，限定 main 返回 3 行。新服务裸名写法直接返回 3 行|
|4　停写增量|6.89|零写入漂移被阻断，漂移和未纳管对象均保留，清单未改。恢复测试对象后，新增 2 个、修改 1 个及其列注释、删除 1 个，增量执行 2.09 秒。两端均为 568 个视图、2,306 条列注释|
|5　稳态对账|734.88|滚动锁定后，两端管理员查询及建视图共 4 次均被拒。受控发布返回 200，新增 1 个验证视图。目录 569 个活动视图、2,306 条列注释，空键和空摘要均为 0，分配和所需水位均为 3430，模式 ORDER。稳态 verify 710.75 秒，普通账号直连两副本各 569/569 通过列结构、可查询性、计数和有序样本核对|
|6　独立回退|121.37|停目标服务和目录后，确认旧端已落检查点且无待回放日志，核对快照与原文件摘要。停旧端后，目标版命令行以只读方式枚举 569 个视图。原版服务用新实例从快照独立恢复，569 个视图的定义、注释、列及查询均通过，恢复核验客户端耗时 6.63 秒|

**版本和环境。** 旧版 `1.4.0.3` 内嵌 DuckDB `v1.0.0`，目标为 `v2.0.1`。OceanBase CE 4.2.5.5 两库均按 ORDER 配置。服务全程 `verify-only`，两副本初次启动、隔离中转副本启动、两副本锁定重启的就绪探针均返回 200。启动审计样本依次为 35、21、16、27、27 条，均未见 DDL 或 GET_LOCK。数据库、对象、旧库和溢写空间使用临时内存挂载。生产须按持久化、备份与恢复目标独立配置。

**对账前提。** 仅在隔离区按第 4 章处置版本差异。3 个对象的文本转换共校验 10,055,000 行，1 个平均值视图的 84 组结果在旧端改写前后及两个目标读端均逐值相同。其余视图按全视图计数和每视图有序前 10 行核验。现场共享目录及三个服务副本前后均为 553 个视图和 2,304 条列注释，目录摘要及最高修订不变，重启次数均为 0。演练窗口内核未记录新增存储写超时。

**适用范围。** 本轮使用隔离容器网络，未切换生产流量。快照只读测试限本次文件，抽样不能证明所有业务行逐值一致。裸机、Compose 编排、Helm 和 MySQL 8 为部署参考，需在目标环境另行验收。以上耗时不作为生产停写或恢复时长承诺。
