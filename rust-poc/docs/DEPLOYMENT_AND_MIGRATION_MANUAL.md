# Rust v2 超算引擎生产部署与平滑迁移手册（运维 / DBA 版）

> **适用版本**：`v2.0.1-rust-v2.0.1` 及以上（双形态离线包均已内置迁移工具与建表脚本）
> **架构一句话**：服务本身无状态，不存本地数据文件；数据文件存放在对象存储（S3/OSS），视图定义、字段注释与发布记录统一存放在共享目录库（OceanBase 4.2.5 或 MySQL 8.0），多副本启动时自动同步并在内存中重建视图。

---

## 快速导航：先确认你要做什么

| 场景 | 按什么顺序做 |
|---|---|
| **路线 A：全新部署** | 第 1 章准备 → 第 2 章选一种形态部署（开启权限锁定）→ 第 4 章巡检上线 |
| **路线 B：旧版 C++ 服务平滑迁移到 Rust v2** | 第 1 章准备 → 第 2 章先部署新集群（**暂不锁定管理员 SQL**）→ **第 3 章完整迁移 SOP** |
| **路线 C：已有旧版 Rust 目录升级到当前版本** | 先按 **附录 B** 完成目录表升级，再按第 2 章逐台滚动替换服务 |

### 离线交付包目录结构

```text
容器离线包 (flight-sql-server-<tag>-linux-amd64-container.tar.gz)
├── image/               # 离线容器镜像 tar
├── docker-compose/      # Docker Compose 编排模板与 Nginx 四层代理配置
├── helm/                # Kubernetes Helm Chart
├── k8s/                 # 基础 K8s 清单参考
├── migrations/          # catalog_v2_schema.sql（共享目录建表 SQL）
├── tools/               # migrate_db_to_catalog.py（迁移与对账工具）
└── docs/                # 本手册（内部版 + 对外版）

裸机离线包 (flight-sql-server-<tag>-linux-amd64-standalone.tar.gz)
├── bin/                 # flight_sql_server 可执行程序（Linux amd64）
├── extensions/          # 预装的离线扩展目录（无需联网下载）
├── systemd/             # systemd 服务单元与环境变量模板
├── migrations/          # catalog_v2_schema.sql
├── scripts/             # backup_database.sh
├── tools/               # migrate_db_to_catalog.py
└── docs/                # 本手册（内部版 + 对外版）
```

---

## 第 1 章　上线前准备（运维 + DBA）

### 1.1 端口与网络策略

生产环境建议部署 **至少 2 个副本**，前置四层（TCP）负载均衡且开启**会话亲和**（保证同一连接的预处理查询与事务落在同一副本；**不要使用按单次 RPC 轮询的七层代理**）。

| 端口 | 用途 | 允许访问的来源 | 说明 |
|---|---|---|---|
| **31337**（默认） | 业务查询入口（Flight SQL） | 应用服务、迁移操作机 | 生产应启用 TLS 或置于可信内网 |
| **8080**（默认） | 探活与监控 | 负载均衡探针、监控采集器 | `/healthz`、`/ready`、`/metrics` 无需密码 |
| **管理端口**（默认复用 8080，可独立设 `ADMIN_PORT`） | 受控发布接口 `/admin/v1/*` | **仅限发布系统** | 强校验管理员账号；**严禁向普通业务或计算节点开放**，推荐独立设置 `ADMIN_PORT` 绑定内网管理 IP |

### 1.2 提前准备 4 个独立账号

| 账号用途 | 环境变量 / 使用方 | 权限要求 |
|---|---|---|
| **普通只读查询账号** | `FLIGHT_USERNAME` / `FLIGHT_PASSWORD` | 仅可查受管视图，不能执行任何写入或 DDL |
| **受控管理发布账号** | `ADMIN_USERNAME` / `ADMIN_PASSWORD` | 必须与普通账号**不同用户名且不同密码**；稳态下仅允许调用 `/admin/v1/*` |
| **共享目录服务账号** | `CATALOG_MYSQL_URL` | 对目标目录库拥有 `SELECT / INSERT / UPDATE / DELETE` 及 `SHOW CREATE TABLE`（无需 `CREATE/ALTER`） |
| **共享目录只读对账账号** | 迁移验证使用 | 仅需目录库 `SELECT` 与 `SHOW CREATE TABLE` |

> 另外请用 `openssl rand -hex 32` 生成一串至少 32 字节的随机字符串作为 `SECRET_KEY`，**同一集群所有副本必须填完全相同的值**。

### 1.3 校验并解包离线交付物

**情况 A：裸机 / 虚拟机部署**

```bash
# 在目标服务器执行（替换为实际版本号）
export VERSION="v2.0.1-rust-v2.0.2"
cd "/opt/releases/${VERSION}"
sha256sum -c SHA256SUMS.txt

mkdir -p /opt/flight-sql
tar -xzf "flight-sql-server-${VERSION}-linux-amd64-standalone.tar.gz" -C /opt/flight-sql

# 断网自检：输出 "Engine self-test PASSED" 即通过
mkdir -p /tmp/duckdb_spill
/opt/flight-sql/bin/flight_sql_server \
  --self-test --duckdb-sandbox=true \
  --duckdb-extension-dir=/opt/flight-sql/extensions
```

**情况 B：Docker / Kubernetes 部署**

```bash
export VERSION="v2.0.1-rust-v2.0.2"
cd "/opt/releases/${VERSION}"
sha256sum -c SHA256SUMS.txt

mkdir -p /opt/flight-sql-pkg
tar -xzf "flight-sql-server-${VERSION}-linux-amd64-container.tar.gz" -C /opt/flight-sql-pkg

# 导入离线镜像并确认镜像存在
docker load -i "/opt/flight-sql-pkg/image/flight-sql-server-${VERSION}-linux-amd64.tar"
docker image inspect "flight-sql-server:${VERSION}" --format '{{.Id}}'
```

> 如需推送至内网私有镜像仓，执行 `docker tag` 后 `docker push` 即可。

### 1.4 初始化共享目录库（DBA 执行）

1. 在 **OceanBase 4.2.5（MySQL 模式）** 或 **MySQL 8.0** 中新建专用库（如 `catalog_v2`），默认字符集必须为 `utf8mb4`、排序规则为 `utf8mb4_bin`：

```sql
CREATE DATABASE IF NOT EXISTS catalog_v2
  DEFAULT CHARACTER SET utf8mb4
  COLLATE utf8mb4_bin;
```

2. 执行离线包内的建表脚本（裸机包在 `/opt/flight-sql/migrations/`，容器包在 `/opt/flight-sql-pkg/migrations/`）：

```bash
# 替换为实际目录库地址、端口与 DBA 账号（例如 OceanBase 常用 2881、MySQL 常用 3306）
export DB_HOST="ob-host"
export DB_PORT="2881"
export DBA_USER="dba_user@tenant"

mysql -h "$DB_HOST" -P "$DB_PORT" -u "$DBA_USER" -p catalog_v2 \
  < /opt/flight-sql/migrations/catalog_v2_schema.sql
```

3. **仅 OceanBase 4.2.5 必须额外执行下面 2 句（MySQL 8.0 跳过）**：

```sql
ALTER TABLE engine_catalog_rev_alloc AUTO_INCREMENT_MODE = 'ORDER';
SHOW CREATE TABLE engine_catalog_rev_alloc;
```

**通过标准**：`SHOW CREATE TABLE` 输出中必须出现 `AUTO_INCREMENT_MODE = 'ORDER'`，且库中已存在 4 张表：`engine_catalog_rev_alloc`、`engine_catalog_views`、`engine_catalog_column_comments`、`engine_catalog_publish_receipts`。

---

## 第 2 章　部署 Rust v2 服务（三选一）

> **生产必填的 12 个核心配置**（三种形态完全一致，其余参数默认即可，完整列表见附录 A）：
> 1. `RUN_MODE=multi-instance`（多副本无状态模式）
> 2. `DATABASE_FILENAME=`（留空，纯内存启动）
> 3. `FLIGHT_USERNAME` / `FLIGHT_PASSWORD`（普通只读查询账号）
> 4. `ADMIN_USERNAME` / `ADMIN_PASSWORD`（管理员账号，禁与普通账号同名或同密码）
> 5. `ADMIN_RESTRICT_TO_MANAGED_ACTIONS`（**全新部署直接填 `true`**；**需要从旧版 C++ 迁移时先填 `false`**，等第 3 章 Step 5 再改回 `true`）
> 6. `SECRET_KEY`（所有副本一致，至少 32 字节随机串）
> 7. `CATALOG_MYSQL_URL`（如 `mysql://user%40tenant:pass@host:2881/catalog_v2`，用户名含 `@` 须编码为 `%40`）
> 8. `CATALOG_SCHEMA_MODE=verify-only`（生产只校验表结构，不执行任何建表/改表）
> 9. `SANDBOX_ALLOWED_DIRECTORIES`（收窄到实际业务目录前缀，如 `s3://my-bucket/lake/`，不要只填 `s3://`）
> 10. `S3_ENDPOINT` / `S3_ACCESS_KEY` / `S3_SECRET_KEY` / `S3_URL_STYLE`（`path` 或 `vhost`）/ `S3_USE_SSL=true`
> 11. `S3_CA_CERT_PATH`（内网私有 HTTPS 证书路径；公网可信证书可留空）
> 12. `DUCKDB_MEMORY_LIMIT`（建议设为单机/容器内存上限的 65% 左右，如 6GB 容器填 `4GB`）与 `DUCKDB_TEMP_DIRECTORY`（每副本独享本地盘）

### 2.1 方式一：Linux 裸机 / 虚拟机（`systemd`）

在每台服务器上执行：

```bash
# 1. 创建非 root 运行账号与独立临时盘目录
groupadd -r flight 2>/dev/null || true
useradd -r -g flight -s /sbin/nologin flight 2>/dev/null || true
install -d -o flight -g flight -m 0700 /data/duckdb_spill

# 2. 安装程序与配置文件
install -m 0755 /opt/flight-sql/bin/flight_sql_server /usr/local/bin/flight_sql_server
install -m 0600 /opt/flight-sql/systemd/.env.example /etc/flight-sql-server.env
install -m 0644 /opt/flight-sql/systemd/flight-sql-server.service /etc/systemd/system/flight-sql-server.service

# 3. 编辑 /etc/flight-sql-server.env，填写上述 12 个必填项
#    并确认 DUCKDB_EXTENSION_DIR=/opt/flight-sql/extensions
#    与 DUCKDB_TEMP_DIRECTORY=/data/duckdb_spill

# 4. 启动并检查就绪
systemctl daemon-reload
systemctl enable --now flight-sql-server
systemctl status flight-sql-server --no-pager
curl -fsS http://127.0.0.1:8080/ready && echo " READY OK"
```

**通过标准**：`/ready` 返回 HTTP `200`，且 `journalctl -u flight-sql-server -n 50` 中可见 `verify-only catalog schema verified` 与 `Server ready`。多台全部就绪后，加入前置 Nginx/L4 负载均衡后端。

### 2.2 方式二：Docker / Docker Compose

```bash
cd /opt/flight-sql-pkg/docker-compose

# 1. 复制配置模板并修改权限
cp .env.example .env
chmod 600 .env
mkdir -p ./config
# 如使用内网私有 CA 证书，将 ca.crt 放入 ./config/，并在 .env 中填 S3_CA_CERT_PATH=/etc/flight-config/ca.crt

# 2. 编辑 .env：填写 12 个必填项；将 FLIGHT_IMAGE 改为已导入的不可变版本
#    如启用内置 Nginx 代理（--profile lb），同时确认 NGINX_IMAGE 与 BIND_ADDRESS（对外服务勿留 127.0.0.1）

# 3. 校验编排并启动双副本 + Nginx 四层代理（若使用外部四层 LB，去掉 --profile lb 即可）
docker compose config --quiet
docker compose --profile lb up -d
docker compose ps

# 4. 检查两个副本均已就绪
docker compose exec -T flight-a curl -fsS http://127.0.0.1:8080/ready && echo " A OK"
docker compose exec -T flight-b curl -fsS http://127.0.0.1:8080/ready && echo " B OK"
```

> 后续修改 `.env` 滚动重启时，逐台执行：`docker compose up -d --no-deps --force-recreate flight-a`，等 `/ready` 返回 `200` 后再重建 `flight-b`。

### 2.3 方式三：Kubernetes（Helm）

```bash
# 1. 创建命名空间与敏感凭据 Secret（不要把密码明文写进 values.yaml）
kubectl create namespace data-workshop --dry-run=client -o yaml | kubectl apply -f -
kubectl -n data-workshop create secret generic flight-sql-secret \
  --from-literal=FLIGHT_PASSWORD='<普通查询密码>' \
  --from-literal=ADMIN_PASSWORD='<管理员密码>' \
  --from-literal=SECRET_KEY='<32字节以上随机密钥>' \
  --from-literal=CATALOG_MYSQL_URL='mysql://user%40tenant:pass@ob-host:2881/catalog_v2' \
  --from-literal=S3_ACCESS_KEY='<AK>' \
  --from-literal=S3_SECRET_KEY='<SK>'

# 2. 复制并编辑 values-prod.yaml（设定 image.repository、image.tag=<VERSION>、
#    secrets.existingSecret=flight-sql-secret、config.sandboxAllowedDirectories 等）
cp /opt/flight-sql-pkg/helm/flight-sql-server/values.yaml values-prod.yaml

# 3. 预检渲染并安装
helm lint /opt/flight-sql-pkg/helm/flight-sql-server -f values-prod.yaml
helm upgrade --install flight-sql /opt/flight-sql-pkg/helm/flight-sql-server \
  -n data-workshop -f values-prod.yaml --atomic --wait

# 4. 确认所有 Pod Ready（Deployment 名称与 Helm release 名 flight-sql 一致）
kubectl -n data-workshop rollout status deployment/flight-sql
kubectl -n data-workshop get pods -o wide
```

> **注意**：不要把管理端口或 `/admin/v1/*` 暴露到对外业务 Ingress；用 K8s `NetworkPolicy` 限制仅发布服务可访问管理端口。

---

## 第 3 章　旧版 C++ 平滑迁移到 Rust v2 标准操作流程（SOP）

### 迁移全局流程图

```text
【阶段一：不停服准备（可提前白天完成）】
  Step 0 配置迁移机变量
    ↓
  Step 1 旧库摸底审计（只读，约 1 分钟）
    ↓
  Step 2 处置阻断项（物理表转文件 / 非法命名 / 跨版本字段确认）
    ↓
  Step 3 全量预迁移 + 全量核验（500+ 视图约 5~7 分钟）

══════════════════════ 业务停写窗口开始（预计 5~15 分钟） ══════════════════════

【阶段二：停写切换与锁死权限】
  Step 4 冻结旧库写入 → 增量同步（diff，约 2 秒）
    ↓
  Step 5 逐台开启 ADMIN_RESTRICT_TO_MANAGED_ACTIONS=true → 只读账号全量对账
    ↓
  Step 6 灰度切流（内部验证 → 小流量 → 全量）并签收

【应急预案（任意一步发现不可解释异常时立即执行）】
  Step 7 停放量 → 切回保留待命的旧版 C++ 服务（10 分钟内恢复）
```

> **为什么推荐在线抽取（`--source-flight`）而不是直接读旧 `.db` 文件？**
> 现役旧版 C++ `1.4.0.3` 内嵌的是 DuckDB `v1.0.0`，新版 Rust 是 DuckDB `v2.0.1`。直接在线连旧服务（或由旧服务导出 JSON 中转）完全不受跨大版本 `.db` 存储文件格式差异影响，且全程只读、不锁旧库。

---

### Step 0：准备迁移操作机与变量（一次性设置）

迁移操作机需要安装 Python 3 及依赖包：`adbc-driver-flightsql`、`pyarrow`、`PyMySQL`（可提前离线安装）。然后在一个受保护的终端窗口中先配置好变量（避免在每条命令里反复手打）：

```bash
umask 077
mkdir -p /opt/migration-work

# 迁移脚本路径（按实际解包目录填写）
export MIG_TOOL="/opt/flight-sql/tools/migrate_db_to_catalog.py"
export WORK_DIR="/opt/migration-work"

# 旧版 C++ 服务地址与只读账号
export OLD_URI="grpc://10.0.0.10:31337"
export OLD_USER="legacy_user"
export OLD_PASS="<旧服务密码>"

# 新版 Rust v2 集群地址与账号（Step 3~4 期间目标集群须为 ADMIN_RESTRICT_TO_MANAGED_ACTIONS=false）
export NEW_URI="grpc://10.0.0.20:31337"
export ADMIN_USER="operator"
export ADMIN_PASS="<新服务管理员密码>"
export READER_USER="reader"
export READER_PASS="<新服务普通只读密码>"

# 新版 Rust v2 每个副本的直连地址（用于 Step 5 逐副本对账，逗号分隔）
export READER_URIS="grpc://10.0.0.21:31337,grpc://10.0.0.22:31337"

# 共享目录只读对账账号（仅需 SELECT 与 SHOW CREATE TABLE）
export CATALOG_RO_URL="mysql://ro_user%40tenant:ro_pass@ob-host:2881/catalog_v2"

# 允许访问的对象存储目录前缀（与服务端 SANDBOX_ALLOWED_DIRECTORIES 一致）
export ALLOWED_PREFIX="s3://my-bucket/lake/"
```

> 若服务端启用了 HTTPS/TLS，在后续所有 `python3 "$MIG_TOOL"` 命令末尾加上 `--tls-root-certs /path/to/ca.crt`（切勿使用 `--tls-skip-verify`）。

---

### Step 1：【不停服】旧库摸底审计（约 1 分钟）

**执行角色**：运维 + DBA（纯只读，不影响旧服务任何业务）

```bash
python3 "$MIG_TOOL" \
  --mode audit \
  --source-flight "$OLD_URI" --source-user "$OLD_USER" --source-password "$OLD_PASS" \
  --allowed-prefix "$ALLOWED_PREFIX" \
  --export-json "$WORK_DIR/raw_snapshot.json" \
  --audit-report-json "$WORK_DIR/audit_report.json"
```

**如何看结果**：打开屏幕输出和 `$WORK_DIR/audit_report.json`，重点检查下面 6 项：
1. `Views` / `Column Comments` 总数是否与业务台账一致；
2. `Local Tables`：是否大于 `0`（无状态模式不支持本地物理表，必须先转存对象存储）；
3. `Non-main Schemas`：是否非空（目前仅托管 `main` schema）；
4. 命名冲突：是否存在**尾随空格**或**仅大小写不同**的重名视图/列；
5. 路径告警：是否存在通配符路径（如 `*.parquet`）、字面量表（如 `FROM 's3://...'`）或落在 `ALLOWED_PREFIX` 之外的路径；
6. `Custom Macros`：是否有自定义宏（如有，审核后放入新版 `INIT_SQL_COMMANDS_FILE`）。

---

### Step 2：【不停服】处置审计发现的问题（按需执行）

如果 Step 1 全部为 0 告警，直接跳到 **Step 3**。否则按下面 4 张处置卡逐项处理：

#### 处置卡 A：旧库有残留本地物理表（`Local Tables > 0`）
> 如果该表仍需要实时写入，必须先迁走写入链路；如果仅作静态数据读取，按以下 3 步转为“对象存储列式文件 + 同名视图”：

```sql
-- 在旧版服务上执行：
-- 1. 导出到对象存储（使用不覆盖已有文件的新路径）
COPY (SELECT * FROM "表名") TO 's3://my-bucket/lake/migrated/表名.parquet' (FORMAT PARQUET);

-- 2. 核对行数与前 10 行完全一致
SELECT COUNT(*) FROM "表名";
SELECT COUNT(*) FROM read_parquet('s3://my-bucket/lake/migrated/表名.parquet');

-- 3. 原表改名备份（保留到上线验收完再清理），建同名视图替代
ALTER TABLE "表名" RENAME TO "表名_legacy_bak";
CREATE VIEW "表名" AS SELECT * FROM read_parquet('s3://my-bucket/lake/migrated/表名.parquet');
```

#### 处置卡 B：非法命名、非 `main` schema、字面量表或通配符路径
- **非 `main` schema 视图**：迁回 `main` 并更新上游引用（迁移工具默认拦截非 `main` 视图，禁止强行导入）。
- **尾随空格 / 大小写重名**：清理视图名或列名末尾的空格，消除仅大小写不同的重名对象。
- **字面量表引用（`FROM 's3://...'`）**：改写为标准 `FROM read_parquet('s3://...')`（新版安全策略禁止普通用户使用字面量表）。
- **通配符路径（`*.parquet`）**：建议固化为明确的文件路径列表，并将路径纳入 `SANDBOX_ALLOWED_DIRECTORIES` 允许范围。

#### 处置卡 C：两项跨版本（v1.0.0 → v2.0.1）数据差异提前确认
1. **列式 JSON 逻辑列类型变化（`VARCHAR` → `JSON`）**：旧版 `v1.0.0` 读出为 `VARCHAR` 的列，新版 `v2.0.1` 会识别为 `JSON`（核验阶段会明确报出涉及哪几个视图和哪几列）。
   - **稳妥做法（推荐，零重写数据）**：在对应视图中显式写 `CAST(字段名 AS VARCHAR) AS 字段名`，保持与旧版完全一致的字段类型契约；
   - **或接受新类型**：由应用/业务方确认下游驱动与报表完全兼容 `JSON` 类型后签字放行。
2. **`DECIMAL(18,2)` 求 `AVG` 的末位浮点精度**：两个版本对定点数求平均时，`COUNT` 和 `SUM` 100% 一致，但 `AVG` 结果可能相差极小浮点末位（1 ULP）。如涉及高精度金额报表，切流前需按业务分组比对原值并确认舍入口径。
3. *(注：连续 `INNER JOIN` 的左结合括号渲染差异，迁移工具已内置精确兼容，无需人工改 SQL。)*

#### 处置卡 D（可选）：源/目标网络物理隔离时的离线 JSON 中转
如果迁移机无法同时连到旧集群和新集群：
1. 在旧集群侧跑 Step 1 得到 `clean_snapshot.json`，计算 `sha256sum clean_snapshot.json > clean.sha256`；
2. 先将底层对象存储数据同步到目标区；
3. 将 JSON 文件与校验文件拷到新集群侧，校验 `sha256sum -c clean.sha256` 后，在 Step 3 命令中把 `--source-flight / --source-user / --source-password` 替换为 `--source-json "$WORK_DIR/clean_snapshot.json"` 即可。

---

### Step 3：【不停服】全量预迁移与核验（500+ 视图约 5~7 分钟）

**前置确认**：Step 2 处置完毕后，先重跑一次 Step 1 确认阻断项已清零；目标新集群已按第 2 章启动且 `/ready` 为 `200`（此时保持 `ADMIN_RESTRICT_TO_MANAGED_ACTIONS=false`）。

```bash
# 1. 预演（dry-run，不向目标写入任何内容）
python3 "$MIG_TOOL" \
  --mode apply --dry-run \
  --source-flight "$OLD_URI" --source-user "$OLD_USER" --source-password "$OLD_PASS" \
  --target-flight "$NEW_URI" --target-user "$ADMIN_USER" --target-password "$ADMIN_PASS"

# 2. 正式全量导入（按依赖顺序建视图与注释，并在全部校验通过后生成归属清单 managed.json）
python3 "$MIG_TOOL" \
  --mode apply --smoke-explain \
  --managed-manifest "$WORK_DIR/managed.json" \
  --source-flight "$OLD_URI" --source-user "$OLD_USER" --source-password "$OLD_PASS" \
  --target-flight "$NEW_URI" --target-user "$ADMIN_USER" --target-password "$ADMIN_PASS"

# 3. 独立执行一次全量严格核验
python3 "$MIG_TOOL" \
  --mode verify --smoke-explain \
  --source-flight "$OLD_URI" --source-user "$OLD_USER" --source-password "$OLD_PASS" \
  --target-flight "$NEW_URI" --target-user "$ADMIN_USER" --target-password "$ADMIN_PASS"
```

**通过标准**：命令退出码为 `0`，输出中 `failed=0`、缺失视图 `0`、多余视图 `0`、定义差异 `0`、列类型差异 `0`、注释差异 `0`、`EXPLAIN` 全部通过，且 `$WORK_DIR/managed.json` 已生成（妥善备份，Step 4 必须继续使用同一份文件）。

---

### ══════════ 业务停写窗口开始（预计 5~15 分钟）══════════

### Step 4：【停写窗口】增量同步（约 2 秒）

**执行前必须确认**：
- 已暂停所有对旧版服务的新建/修改/删除视图、改注释及后台数据发布任务；
- 已排空旧服务在途写入请求；
- **停写状态需保持到 Step 5 全量对账完成**。

```bash
# 1. 预览增量差异（不执行写入）
python3 "$MIG_TOOL" \
  --mode diff --dry-run \
  --managed-manifest "$WORK_DIR/managed.json" \
  --source-flight "$OLD_URI" --source-user "$OLD_USER" --source-password "$OLD_PASS" \
  --target-flight "$NEW_URI" --target-user "$ADMIN_USER" --target-password "$ADMIN_PASS"

# 2. 执行增量新增与修改（默认安全策略：绝不自动删除目标端多余视图）
python3 "$MIG_TOOL" \
  --mode diff \
  --managed-manifest "$WORK_DIR/managed.json" \
  --source-flight "$OLD_URI" --source-user "$OLD_USER" --source-password "$OLD_PASS" \
  --target-flight "$NEW_URI" --target-user "$ADMIN_USER" --target-password "$ADMIN_PASS"
```

**特殊情况处理**：
- **若确实需要清理旧库已删掉的视图**：先人工核对 `--dry-run` 列出的待删清单无误后，再显式加上 `--prune-deleted` 执行一次 `diff`，随后重跑 `verify --smoke-explain`。
- **若工具报错 `drifted_zero_write`、`SKIP DRIFTED` 或 `SKIP UNMANAGED`**：说明目标库中存在**外部写者改过或未纳入本次迁移的视图**，工具已主动中止保护现场。请立即暂停，人工核查该视图归属后再决定是否单独处理，**严禁直接跳过或强删**。

---

### Step 5：【停写窗口】锁死管理权限并执行最终全量对账

**1. 滚动锁死生产管理权限**：
将目标 Rust v2 集群所有副本的配置修改为：
- `ADMIN_RESTRICT_TO_MANAGED_ACTIONS=true`
- `CATALOG_SCHEMA_MODE=verify-only`

按第 2 章方式**逐台滚动重启**，确认每台 `/ready` 均返回 HTTP `200`。

**2. 验证权限锁定生效**：
- 用管理员账号向 `:31337` 尝试执行任意 SQL（如 `SELECT 1` 或 `CREATE VIEW`），必须返回 `PERMISSION_DENIED`；
- 普通只读账号在 `:31337` 查询视图正常；发布系统经管理端口 `/admin/v1/*` 受控发布正常。

**3. 执行最终“源端 × 目录库 × 全部目标副本（普通只读账号）”四端全量对账**：

> 此时管理员在 `:31337` 已被锁死，因此不传 `--target-flight`，改由目录只读账号 + 普通查询账号逐副本直连核验：

```bash
# 将 TOTAL_VIEWS 设为迁移视图总数（或略大于总数，如 600），覆盖全部视图的计数与前 10 行有序样本比对
export TOTAL_VIEWS=600
python3 "$MIG_TOOL" \
  --mode verify \
  --source-flight "$OLD_URI" --source-user "$OLD_USER" --source-password "$OLD_PASS" \
  --verify-catalog-mysql-url "$CATALOG_RO_URL" \
  --verify-reader-flights "$READER_URIS" \
  --reader-user "$READER_USER" --reader-password "$READER_PASS" \
  --sample-compare "$TOTAL_VIEWS"
```

**通过标准（缺一不可）**：
- 命令退出码为 `0`；
- 共享目录核验：活动视图数与列注释数精确一致、`canonical_key` 空值 = `0`、`definition_digest` 空值 = `0`、分配水位 `allocated >= required`、OceanBase 顺序模式 `ORDER` 正常；
- 每个目标副本核验：普通只读账号逐视图 `LIMIT 0`、字段结构、`COUNT(*)` 及前 10 行有序样本与旧端 **100% 一致**。

---

### Step 6：灰度切流与上线签收

1. **排空旧连接并切换入口**：按“内部运维验证 → 小比例业务流量 → 全量业务流量”逐步将应用入口切向新版四层负载均衡；应用需**重建连接并重新准备预编译语句**（新旧版本句柄不可混用）。
2. **保留旧版待命**：旧版 C++ 服务与原 `.db` 文件**保持只读待命**（建议保留至少 24~72 小时观察期），经业务方签字确认稳定后再下线。

**上线签收检查单（全部打勾后解除停写）**：
- [ ] 所有 Rust v2 副本 `/ready` 为 `200`，零重启，运行于非 root 账号
- [ ] `CATALOG_SCHEMA_MODE=verify-only` 且 `ADMIN_RESTRICT_TO_MANAGED_ACTIONS=true`
- [ ] `SANDBOX_ALLOWED_DIRECTORIES` 已收紧至最小业务前缀，对象存储 HTTPS 校验已开启
- [ ] Step 5 四端全量对账命令退出 `0`，核心业务报表人工抽查无误
- [ ] 旧版服务只读待命可用，备份与迁移证据目录已归档

---

### Step 7：应急回退（10 分钟内恢复旧服务）

**触发条件**：切流后出现数据口径异常、核心视图不可查、副本持续 `/ready != 200` 或权限异常。

1. **立即停写止损**：停止业务写入与数据发布任务，保全当前新版目录库快照、发布回执表与服务日志（切勿直接删库）。
2. **直连验证旧版待命服务**：确认旧版 C++ 服务进程正常、核心视图可查且数据完整。
3. **切回入口并重建连接**：将四层负载均衡切回旧版 C++ 服务，排空新版连接；通知应用刷新连接池、重建预处理句柄。
4. **核对差异后解冻**：若切流后新环境已有新增发布记录，由 DBA 按回执表核对补偿后再恢复写入。**不要用新版数据逆向覆盖旧 `.db`**；下次重新上线前需重新从 Step 1 开始审计与增量对账。

---

## 第 4 章　日常监控与高频故障速查

### 4.1 必配监控与告警

每台副本暴露 `http://<POD_IP>:8080/healthz`（存活）、`/ready`（就绪）和 `/metrics`（Prometheus 指标）：

| 监控项 | 告警阈值（建议初始值） | 直接处理动作 |
|---|---|---|
| `/ready` 状态码 | 连续 3 次非 `200` | 立即从负载均衡摘除该副本，查看启动/同步日志 |
| `flight_sql_catalog_broken_views_count` | `> 0` | 检查该视图 SQL 依赖或底层对象存储文件是否缺失 |
| `flight_sql_catalog_sync_errors_total` | 持续增长 | 检查副本到 OceanBase/MySQL 的网络、账号权限与数据库负载 |
| `flight_sql_pool_active_connections / flight_sql_pool_size` | 持续 5 分钟 `> 85%` | 排查慢查询或未关闭的客户端连接/长事务 |
| 临时溢写盘使用率（`DUCKDB_TEMP_DIRECTORY`） | `> 80%` | 排查超大排序/聚合查询，必要时限流或扩容本地盘 |

### 4.2 高频报错速查表

| 报错关键词 / 现象 | 常见原因 | 怎么处理 |
|---|---|---|
| 启动报错 `verify-only: ...` | 目录库缺表/缺列、排序规则不是 `utf8mb4_bin`、缺少摘要、水位落后或 OceanBase 未开 `ORDER` | 检查建表 SQL（第 1.4 节）或按 **附录 B** 完成旧库停写升级 |
| `PERMISSION_DENIED`（管理员调 `:31337`） | 生产已开启 `ADMIN_RESTRICT_TO_MANAGED_ACTIONS=true` | 属预期保护行为；发布视图请走管理端口 `POST /admin/v1/publish-view` |
| `CATALOG_VIEW_NOT_READY`（503） | 客户端要求的新版本视图尚未同步到该副本或视图处于隔离态 | 客户端重试其他副本；若全集群持续报错，检查目录同步日志 |
| `CATALOG_VIEW_PROOF_MISMATCH`（412） | 查询实际访问了未在请求头声明的受管视图，或视图定义在查询中途变更 | 检查调用方 `x-required-views` 清单是否漏传传递依赖视图 |
| `CONFLICT`（409） | 并发发布了同一视图，传入的旧版本号或发布代次已过期 | 禁止盲重试；先按响应返回的 `{actualRev, actualPublishGen}` 重新决策 |
| `COMMITTED_LOCAL_APPLY_FAILED`（500） | 目录库已提交成功，但本机内存加载视图失败 | **禁止盲目重发发布请求**；先调 `POST /admin/v1/publish-receipt` 确认回执并排查该副本 |
| `RESOURCE_EXHAUSTED` | 单查询列数/内存超限、并发打满或内存/临时盘耗尽 | 优化查询（加过滤/分页）、降低并发，或按容量公式调大内存上限 |
| 对象存储连接 / TLS 失败 | 端点域名、`path/vhost` 风格、系统时钟偏差或私有 CA 证书未挂载 | 核对 `S3_ENDPOINT`、`S3_URL_STYLE`、`S3_CA_CERT_PATH`；禁止生产关闭 `S3_USE_SSL` |

---

## 附录 A　全量环境变量速查表

以程序源码 `rust-poc/src/config.rs` 及 Flight 服务实现为准，按使用频率分三层，一行一个变量：

### A.1 生产核心必填与常用配置（24 项）

| 变量名 | 程序默认值 | 说明 |
|---|---|---|
| `RUN_MODE` | `standalone` | 运行模式；生产多副本必须设为 `multi-instance` |
| `DATABASE_FILENAME` | `""` | 本地持久化 `.db` 路径；生产无状态多副本**必须留空** |
| `FLIGHT_USERNAME` | `flight_username` | 普通只读查询用户名（不含冒号） |
| `FLIGHT_PASSWORD` | `""` | 普通只读查询密码（必填） |
| `ADMIN_USERNAME` | `""` | 管理员用户名（与普通账号不同名） |
| `ADMIN_PASSWORD` | `""` | 管理员密码（与普通密码不同） |
| `ADMIN_RESTRICT_TO_MANAGED_ACTIONS` | `false` | `true` 时锁死管理员在 `:31337` 的任意 SQL/DDL，仅放行 `/admin/v1/*`；**生产稳态必须 `true`** |
| `SECRET_KEY` | `""` | 令牌与句柄签名密钥（≥32 字节随机串，多副本一致） |
| `CATALOG_MYSQL_URL` | `""` | 共享目录连接串（`mysql://user:pass@host:port/db`，用户名中 `@` 编码为 `%40`） |
| `CATALOG_SCHEMA_MODE` | `auto` | 目录校验模式；**生产必须显式设为 `verify-only`** |
| `DUCKDB_SANDBOX` | 自动开启 | 生产显式设为 `true`，锁定内核沙箱 |
| `SANDBOX_ALLOWED_DIRECTORIES` | `s3://` | 允许读取的最小对象存储前缀（逗号分隔，如 `s3://bucket/lake/`） |
| `S3_ENDPOINT` | `""` | 对象存储域名及可选端口 |
| `S3_ACCESS_KEY` | `""` | 对象存储 Access Key |
| `S3_SECRET_KEY` | `""` | 对象存储 Secret Key |
| `S3_REGION` | `us-east-1` | 对象存储 Region |
| `S3_USE_SSL` | `true` | 是否强制 HTTPS（≥ TLS 1.2）；生产保持 `true` |
| `S3_URL_STYLE` | `path` | 访问风格：`path` 或 `vhost`（阿里云/专有云 OSS 通常为 `vhost`） |
| `S3_CA_CERT_PATH` | `""` | 私有 HTTPS CA 证书文件绝对路径（服务用户须可读） |
| `DUCKDB_EXTENSION_DIR` | `""` | 预装离线扩展目录路径（裸机部署必填） |
| `DUCKDB_MEMORY_LIMIT` | `""` | DuckDB 内存上限（建议设为容器/主机限额的 ~65%，如 `4GB`） |
| `DUCKDB_THREADS` | `""` | DuckDB 计算线程数（建议与分配 CPU 核数匹配，如 `4`） |
| `DUCKDB_TEMP_DIRECTORY` | `/tmp/duckdb_spill` | 外部排序/聚合溢写目录（每副本独享本地盘） |
| `DUCKDB_MAX_TEMP_SIZE` | `20GB` | 临时溢写目录空间上限 |

### A.2 网络、并发与超时调优参数（20 项）

| 变量名 | 程序默认值 | 说明 |
|---|---|---|
| `FLIGHT_HOSTNAME` | `0.0.0.0` | Flight SQL 数据面监听地址 |
| `FLIGHT_PORT` | `31337` | Flight SQL 数据面端口 |
| `HEALTH_PORT` | `8080` | 探活 `/healthz`、`/ready` 与 `/metrics` 端口 |
| `ADMIN_PORT` | `0` | 独立管理面端口；`0` 表示复用 `HEALTH_PORT`，推荐设独立端口（禁与前两者重合） |
| `ADMIN_HOSTNAME` | `""` | 独立管理面监听 IP（留空跟随 `FLIGHT_HOSTNAME`） |
| `CATALOG_POOL_MIN_CONNECTIONS` | `1` | 单副本共享目录最小连接数 |
| `CATALOG_POOL_MAX_CONNECTIONS` | `6` | 单副本共享目录最大连接数（上限 `128`） |
| `CATALOG_SYNC_INTERVAL_MS` | `1000` | 目录增量同步间隔（毫秒，最低 `100`） |
| `CRITICAL_VIEWS` | `""` | 关键视图名（逗号分隔）；冷启校验均可用后 `/ready` 才返 `200` |
| `CONNECTION_POOL_SIZE` | `16` | 单副本本地连接池大小 |
| `QUERY_CONCURRENCY_LIMIT` | `16` | 单副本最大并发查询数 |
| `MAX_EXEC_MEMORY_BYTES` | `268435456` | 单副本参数与结果流内存总预算（默认 256 MiB，支持 `MiB`/`GiB`） |
| `QUERY_TIMEOUT` | `0` | 交互查询超时（秒，`0` 为不限，生产建议设有限值如 `60`） |
| `COPY_TIMEOUT` | `660` | 导出/DDL 超时（秒） |
| `PREPARE_TIMEOUT_SECS` | `30` | 语句准备阶段超时（秒） |
| `METADATA_TIMEOUT_SECS` | `60` | 元数据接口（如 `GetTables`）超时（秒） |
| `TRANSACTION_TTL_SECONDS` | `30` | 空闲显式事务自动回滚超时（秒） |
| `PREPARED_STATEMENT_TTL_SECONDS` | `1800` | 预编译语句句柄空闲清理超时（秒） |
| `LOG_LEVEL` | `info` | 日志级别：`debug` / `info` / `warn` / `error` |
| `LOG_FORMAT` | `text` | 日志格式：`text` 或 `json` |

### A.3 高级与生命周期参数（15 项，一般保持默认）

| 变量名 | 程序默认值 | 说明 |
|---|---|---|
| `DEFAULT_CATALOG` | `""` | 内存模式默认目录名（多副本未填时自动采用默认配置） |
| `READONLY` | `false` | 整实例全局只读开关（开启后管理面写接口亦拒止，仅放行查回执） |
| `DUCKDB_TIMEZONE` | `Asia/Shanghai` | DuckDB 默认时区 |
| `DUCKDB_AUTOINSTALL` | `false` | 扩展自动联网下载开关（生产务必保持 `false`） |
| `PRINT_QUERIES` | `false` | 是否打印查询日志（生产保持 `false`，防敏感数据入日志） |
| `INIT_SQL_COMMANDS` | `""` | 启动初始化 SQL（如已审核的自定义宏） |
| `INIT_SQL_COMMANDS_FILE` | `""` | 启动初始化 SQL 文件路径 |
| `JWT_TTL_SECS` | `86400` | 握手颁发的 Bearer JWT 有效期（秒，默认 24 小时） |
| `SECRET_KEY_PREVIOUS` | `""` | 密钥轮换期的上一代密钥 |
| `SECRET_KEY_PREVIOUS_EXPIRES_AT` | `0` | 上一代密钥自动失效时间戳（Unix 秒，最长 30 天，轮换完移除） |
| `CATALOG_SYNC_INTERVAL` | `0` | 旧秒级同步间隔参数（非零时覆盖毫秒参数，新部署无需设置） |
| `MAX_CONNECTION_AGE_SECS` | `300` | HTTP/2 连接最大存活时间（秒，辅助四层负载均衡再均衡） |
| `MAX_INSTANCE_LIFETIME_SECS` | `0` | 实例最大运行寿命（秒，`0` 为关闭） |
| `PRESTOP_GRACE_SECS` | `2` | 收到 `SIGTERM` 后 `/ready` 变 `503` 的摘流等待时间（秒） |
| `GRACEFUL_SHUTDOWN_TIMEOUT` | `25` | 优雅停机最大排空等待时间（秒） |

---

## 附录 B　已有旧版 Rust 目录库升级至 `verify-only`（DBA 专用）

> **仅当已存在旧版 Rust 目录库（如早期测试库或非 `utf8mb4_bin` 旧库）时执行；全新建库直接走第 1.4 节即可。**

1. **停写并备份**：暂停所有旧服务与发布写者，备份整库和表结构。
2. **补齐增量列与回执表**：按 `migrations/catalog_v2_schema.sql` 顶部注释，给 `engine_catalog_views` 补齐缺失的 `publish_gen`、`definition_digest`、`manifest_digest`、`allowed_manifest_uris` 列，再执行 `catalog_v2_schema.sql` 创建 `engine_catalog_publish_receipts` 等缺失表。
3. **统一二进制排序规则与 OceanBase 顺序分配**：

```sql
ALTER TABLE engine_catalog_views CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
ALTER TABLE engine_catalog_column_comments CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
-- 仅 OceanBase 执行（MySQL 8 跳过）：
ALTER TABLE engine_catalog_rev_alloc AUTO_INCREMENT_MODE = 'ORDER';
```

4. **用单台临时 `auto` 实例回填规范摘要**：在停写维护窗口内，用**一台**配置 `CATALOG_SCHEMA_MODE=auto` 的新版实例启动并等待 `/ready=200`（程序会自动按 DuckDB 2.0.1 规范定义回填 `canonical_key`、`definition_digest` 及水位，**切勿手工对历史原文直接算 SHA-256 代替**），随后关闭该临时实例。
5. **DBA 核验通过后再切回 `verify-only`**：

```sql
SELECT COUNT(*) AS missing_fields
  FROM engine_catalog_views
 WHERE deleted = 0 AND (canonical_key IS NULL OR definition_digest IS NULL);

SELECT COALESCE(MAX(rev), 0) AS allocated,
       (SELECT COALESCE(MAX(revision), 0) FROM engine_catalog_views) AS required_rev
  FROM engine_catalog_rev_alloc;
```

确认 `missing_fields = 0` 且 `allocated >= required_rev` 后，即可全部以 `CATALOG_SCHEMA_MODE=verify-only` 滚动启动生产集群。

---

## 附录 C　容量核算与迁移耗时参考

### 容量规划公式
- **共享目录数据库连接数** ≥ 滚动期间最大副本数 × `CATALOG_POOL_MAX_CONNECTIONS`（默认 6） + DBA/监控余量（例如 2 副本滚动最大 3 副本，建议预留 ≥ 25 连接）。
- **单副本内存限额** ≥ `DUCKDB_MEMORY_LIMIT` + `MAX_EXEC_MEMORY_BYTES` + 进程与连接余量（推荐配置：容器限额 `6Gi` 配 `DUCKDB_MEMORY_LIMIT=4GB`、`MAX_EXEC_MEMORY_BYTES=256MiB`）。
- **单节点临时盘空间** ≥ 同节点副本数 × `DUCKDB_MAX_TEMP_SIZE` + 日志余量。

### 实测迁移耗时参考（用于评估维护窗口）
基于 553 个生产视图 / 2,304 条列注释（含边界集共 569 视图）与 2,000 视图规模的隔离实测：

| 操作 | 规模 | 参考耗时 |
|---|---|---|
| Step 1 旧库摸底审计 | 567 视图 / 2,306 列注释 | ~1 秒 |
| Step 3 全量预迁移（`apply` + `EXPLAIN` 核验） | 567 视图 / 2,851 注释 | ~6.5 分钟（不停服完成） |
| Step 4 停写窗口增量 `diff` | 少量新增/修改/删除 | ~2 秒 |
| Step 5 稳态全量对账（含全视图 `COUNT` + 样本行） | 569 视图 × 双副本 | ~10~12 分钟（如只抽检热点视图可缩短至 1 分钟内） |
| 新副本冷启同步至 `/ready=200` | 2,000 视图 | ~6.5 秒 |
| Step 7 应急回退重启旧服务 | 569 视图 | ~10 秒内恢复服务 |
