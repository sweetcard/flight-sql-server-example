# 部署分册一：Linux 裸机 / 虚拟机（systemd）部署手册

> **适用场景**：在 Linux 物理机或虚拟机上以 `systemd` 服务方式直接运行 Rust v2 超算引擎，不依赖任何容器运行时。
> **前置要求**：开始前请确认已按 [公共总册](./DEPLOYMENT_AND_MIGRATION_MANUAL.md) 第 1 章准备好四层负载均衡、4 个独立账号、`SECRET_KEY` 及共享目录库（`catalog_v2`）。

---

## 第 1 章　裸机离线包目录结构与校验解包

### 1.1 裸机离线包目录结构

交付物文件名：`flight-sql-server-<VERSION>-linux-amd64-standalone.tar.gz`

| 目录 | 用途说明 |
|---|---|
| `bin/` | `flight_sql_server` 可执行程序（Linux x86_64） |
| `extensions/` | 预装离线扩展目录（`httpfs`、`aws`、`icu`、`json` 等，无需联网下载） |
| `systemd/` | `flight-sql-server.service` 单元文件与 `.env.example` 配置模板 |
| `migrations/` | `catalog_v2_schema.sql`（共享目录建表 SQL） |
| `scripts/` | `backup_database.sh` 运维辅助脚本 |
| `tools/` | `migrate_db_to_catalog.py`（旧版 C++ 迁移与对账工具） |
| `docs/` | 公共总册、本分册、对外审阅版与高清插图 |

### 1.2 校验、解包与断网自检

在每台目标服务器上执行：

```bash
# 替换为实际交付版本号
export VERSION="v2.0.1-rust-v2.0.4"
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

> 若尚未初始化共享目录库，此时可将 `/opt/flight-sql/migrations/catalog_v2_schema.sql` 交给 DBA 按公共总册第 1.3 节建表。

---

## 第 2 章　安装运行账号、服务单元与核心配置

### 2.1 创建非 root 运行账号与安装程序

在每台目标服务器上执行：

```bash
# 1. 创建专用非 root 账号与独立本地溢写盘目录
groupadd -r flight 2>/dev/null || true
useradd -r -g flight -s /sbin/nologin flight 2>/dev/null || true
install -d -o flight -g flight -m 0700 /data/duckdb_spill

# 2. 安装二进制、环境变量模板与 systemd 单元
install -m 0755 /opt/flight-sql/bin/flight_sql_server /usr/local/bin/flight_sql_server
install -m 0600 /opt/flight-sql/systemd/.env.example /etc/flight-sql-server.env
install -m 0644 /opt/flight-sql/systemd/flight-sql-server.service /etc/systemd/system/flight-sql-server.service
```

> 若对象存储使用内网私有 HTTPS CA 证书，将证书放到如 `/etc/flight-sql/ca.crt`，并确保 `flight` 用户具有只读权限（`chown root:flight /etc/flight-sql/ca.crt && chmod 0640 /etc/flight-sql/ca.crt`）。

### 2.2 填写 `/etc/flight-sql-server.env` 核心配置

编辑 `/etc/flight-sql-server.env`（文件权限保持 `0600`），重点核对下表配置（其余保持默认，全量 59 项见公共总册附录 A）：

| 配置项 | 裸机生产建议值 | 说明 |
|---|---|---|
| `RUN_MODE` | `multi-instance` | 多副本无状态模式 |
| `DATABASE_FILENAME` | 留空 | 纯内存启动，不落本地 `.db` |
| `FLIGHT_USERNAME` / `FLIGHT_PASSWORD` | 按台账填写 | 普通只读查询账号 |
| `ADMIN_USERNAME` / `ADMIN_PASSWORD` | 按台账填写 | 管理员账号（禁与普通账号同名或同密码） |
| `ADMIN_RESTRICT_TO_MANAGED_ACTIONS` | 全新部署 `true` / 迁移期先 `false` | 迁移 Step 5 完成后改回 `true` 滚动生效 |
| `ADMIN_PORT` / `ADMIN_HOSTNAME` | 建议设独立内网管理端口与管理 IP | 严禁对业务网段开放 `/admin/v1/*` |
| `SECRET_KEY` | ≥32 字节随机串 | 同一集群所有主机完全一致 |
| `CATALOG_MYSQL_URL` | `mysql://user%40tenant:pass@host:2881/catalog_v2` | 用户名含 `@` 编码为 `%40` |
| `CATALOG_SCHEMA_MODE` | `verify-only` | 生产只校验目录结构，不建表不改表 |
| `DUCKDB_SANDBOX` | `true` | 锁定内核沙箱 |
| `SANDBOX_ALLOWED_DIRECTORIES` | `s3://my-bucket/lake/` | 收紧到最小业务前缀 |
| `S3_ENDPOINT` / `S3_ACCESS_KEY` / `S3_SECRET_KEY` / `S3_URL_STYLE` / `S3_USE_SSL` | 按实际对象存储填写（`S3_USE_SSL=true`） | 专有云 OSS 常见 `S3_URL_STYLE=vhost` |
| `S3_CA_CERT_PATH` | `/etc/flight-sql/ca.crt`（按需） | 公网可信证书可留空 |
| `DUCKDB_EXTENSION_DIR` | `/opt/flight-sql/extensions` | **裸机必填**，指向解包后的离线扩展目录 |
| `DUCKDB_TEMP_DIRECTORY` | `/data/duckdb_spill` | 每台主机独享本地高速盘 |
| `DUCKDB_MEMORY_LIMIT` / `DUCKDB_THREADS` | 按主机配额（如 `4GB` / `4`） | 与 `flight-sql-server.service` 中 `MemoryMax` 匹配（默认 `6G`，按需调优） |

---

## 第 3 章　启动服务、就绪验收与接入负载均衡

### 3.1 启动与本机就绪检查

在每台服务器上执行：

```bash
systemctl daemon-reload
systemctl enable --now flight-sql-server
systemctl status flight-sql-server --no-pager

# 检查就绪探针（返回 HTTP 200 即就绪）
curl -fsS http://127.0.0.1:8080/ready && echo " READY OK"

# 核对关键启动日志
journalctl -u flight-sql-server -n 50 --no-pager
```

**通过标准**：
1. `systemctl is-active flight-sql-server` 返回 `active`；
2. `http://127.0.0.1:8080/ready` 返回 HTTP `200`；
3. 日志中出现 `verify-only catalog schema verified` 与 `Server ready`，零 `ERROR` / `FATAL`。

### 3.2 接入前置四层负载均衡

所有裸机节点均就绪后，将各节点 `31337` 端口加入前置四层（TCP）负载均衡后端并开启**会话亲和**，健康检查指向各节点 `HTTP :8080/ready`。

> **下一步**：如为全新部署，请转公共总册第 3 章配置监控告警后上线；如需从旧版 C++ 平滑迁移，请回到 [公共总册](./DEPLOYMENT_AND_MIGRATION_MANUAL.md) 第 2 章按 Step 0~7 执行迁移。

---

## 第 4 章　日常配置变更、滚动升级与版本回退

### 4.1 逐台修改配置并滚动重启（如迁移 Step 5 锁死管理权限）

生产集群有 2 台及以上主机时，**严禁同时重启所有节点**，必须逐台串行操作：

```bash
# 在主机 A 执行：修改 /etc/flight-sql-server.env（例如改 ADMIN_RESTRICT_TO_MANAGED_ACTIONS=true）
# 1. 从四层负载均衡摘除主机 A（或依靠停机前 2 秒摘流窗口）
systemctl restart flight-sql-server

# 2. 等待主机 A 完全就绪后再操作主机 B
curl -fsS http://127.0.0.1:8080/ready && echo " HOST A READY"
```

确认主机 A 正常承接查询后，再对主机 B 执行相同步骤。

### 4.2 升级与回退二进制版本

升级前保留上一版本可执行程序与扩展目录（例如备份至 `/opt/flight-sql-prev/`）：

```bash
# 升级示例（逐台执行，替换新版本二进制与扩展目录后重启）
export NEW_VERSION="v2.0.1-rust-v2.0.4"
install -m 0755 "/opt/flight-sql-${NEW_VERSION}/bin/flight_sql_server" /usr/local/bin/flight_sql_server
systemctl restart flight-sql-server
curl -fsS http://127.0.0.1:8080/ready && echo " UPGRADE READY"
```

如需回退上一版本：将 `/opt/flight-sql-prev/bin/flight_sql_server` 覆盖回 `/usr/local/bin/flight_sql_server`，同步切回 `DUCKDB_EXTENSION_DIR`（若跨内核版本），逐台 `systemctl restart flight-sql-server` 并核验 `/ready` 返回 `200`。
