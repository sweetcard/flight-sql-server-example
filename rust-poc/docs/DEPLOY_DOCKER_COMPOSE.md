# 部署分册二：Docker / Docker Compose 部署手册

> **适用场景**：在单机或多机 Linux 服务器上通过 Docker 与 Docker Compose 运行 Rust v2 超算引擎双副本集群（可选内置 Nginx 四层代理或对接外部四层 LB）。
> **前置要求**：开始前请确认宿主机已安装 Docker Engine 与 `docker compose` 插件，并已按 [公共总册](./DEPLOYMENT_AND_MIGRATION_MANUAL.md) 第 1 章准备好 4 个独立账号、`SECRET_KEY` 及共享目录库（`catalog_v2`）。

---

## 第 1 章　容器离线包目录结构与导入镜像

### 1.1 容器离线包相关目录

交付物文件名：`flight-sql-server-<VERSION>-linux-amd64-container.tar.gz`

| 目录 | 用途说明 |
|---|---|
| `image/` | 离线容器镜像 tar（导入后带不可变版本号标签） |
| `docker-compose/` | `docker-compose.yml`、`.env.example` 与 `nginx-stream.conf` 四层代理模板 |
| `migrations/` | `catalog_v2_schema.sql`（共享目录建表 SQL） |
| `tools/` | `migrate_db_to_catalog.py`（旧版 C++ 迁移与对账工具） |
| `docs/` | 公共总册、本分册、对外审阅版与高清插图 |

### 1.2 校验、解包并导入离线镜像

```bash
# 替换为实际交付版本号
export VERSION="v2.0.1-rust-v2.0.4"
cd "/opt/releases/${VERSION}"
sha256sum -c SHA256SUMS.txt

mkdir -p /opt/flight-sql-pkg
tar -xzf "flight-sql-server-${VERSION}-linux-amd64-container.tar.gz" -C /opt/flight-sql-pkg

# 导入离线镜像并核对镜像 ID
docker load -i "/opt/flight-sql-pkg/image/flight-sql-server-${VERSION}-linux-amd64.tar"
docker image inspect "flight-sql-server:${VERSION}" --format '{{.Id}} {{json .RepoTags}}'
```

> 若尚未初始化共享目录库，此时可将 `/opt/flight-sql-pkg/migrations/catalog_v2_schema.sql` 交给 DBA 按公共总册第 1.3 节建表。

---

## 第 2 章　准备 `.env` 与私有 CA 证书

### 2.1 初始化编排目录与证书

```bash
cd /opt/flight-sql-pkg/docker-compose

cp .env.example .env
chmod 600 .env
mkdir -p ./config

# 如对象存储使用内网私有 HTTPS CA 证书，将 ca.crt 放入 ./config/
# 容器内默认只读挂载路径为 /etc/flight-config/ca.crt
```

### 2.2 编辑 `.env` 核心配置

打开 `/opt/flight-sql-pkg/docker-compose/.env`，重点核对以下配置项（全量 59 项见公共总册附录 A）：

| 配置项 | Compose 生产建议值 | 说明 |
|---|---|---|
| `FLIGHT_IMAGE` | `flight-sql-server:v2.0.1-rust-v2.0.4` | 填已导入的不可变版本，禁止 `:latest` |
| `NGINX_IMAGE` | `nginx:1.27.5-alpine`（内网已导入镜像） | 仅启用 `--profile lb` 内置代理时需要 |
| `BIND_ADDRESS` | 宿主机内网业务 IP（如 `10.0.0.20`） | 模板默认 `127.0.0.1`，对外提供服务须改为内网 IP |
| `MEMORY_LIMIT` | `6g`（按宿主机配额） | 单容器内存硬限额，同时禁用 swap 膨胀 |
| `RUN_MODE` | `multi-instance` | 多副本无状态模式 |
| `DATABASE_FILENAME` | 留空 | 纯内存启动 |
| `FLIGHT_USERNAME` / `FLIGHT_PASSWORD` | 按台账填写 | 普通只读查询账号 |
| `ADMIN_USERNAME` / `ADMIN_PASSWORD` | 按台账填写 | 管理员账号（禁与普通账号同名或同密码） |
| `ADMIN_RESTRICT_TO_MANAGED_ACTIONS` | 全新部署 `true` / 迁移期先 `false` | 迁移 Step 5 完成后改回 `true` 逐台重建 |
| `ADMIN_PORT` / `ADMIN_HOSTNAME` | 推荐设独立管理端口 | 严禁将管理端口映射到业务网段 |
| `SECRET_KEY` | ≥32 字节随机串 | 双副本共享同一密钥 |
| `CATALOG_MYSQL_URL` | `mysql://user%40tenant:pass@host:2881/catalog_v2` | 用户名含 `@` 编码为 `%40` |
| `CATALOG_SCHEMA_MODE` | `verify-only` | 生产只校验结构，不建表不改表 |
| `DUCKDB_SANDBOX` / `SANDBOX_ALLOWED_DIRECTORIES` | `true` / `s3://my-bucket/lake/` | 收紧至最小业务前缀 |
| `S3_ENDPOINT` / `S3_ACCESS_KEY` / `S3_SECRET_KEY` / `S3_URL_STYLE` / `S3_USE_SSL` | 按对象存储填写（`S3_USE_SSL=true`） | 专有云 OSS 常见 `S3_URL_STYLE=vhost` |
| `S3_CA_CERT_PATH` | `/etc/flight-config/ca.crt`（按需） | 对应宿主机 `./config/ca.crt` |
| `DUCKDB_MEMORY_LIMIT` / `DUCKDB_THREADS` | `4GB` / `4`（配 `MEMORY_LIMIT=6g`） | 编排已为 `flight-a`、`flight-b` 自动挂载独立临时卷 `spill-a` / `spill-b` |

---

## 第 3 章　启动双副本集群与就绪验收

### 3.1 校验编排并启动

```bash
cd /opt/flight-sql-pkg/docker-compose

# 1. 静态语法与必填变量校验
docker compose config --quiet

# 2. 启动双副本 + 内置 Nginx 四层代理（端口 31337，已开启连接亲和）
#    若前置已有外部四层负载均衡，去掉 "--profile lb" 仅启动 flight-a 与 flight-b 即可
docker compose --profile lb up -d
docker compose ps
```

### 3.2 就绪探针与日志验收

```bash
cd /opt/flight-sql-pkg/docker-compose

# 检查两个副本均已就绪
docker compose exec -T flight-a curl -fsS http://127.0.0.1:8080/ready && echo " FLIGHT-A READY"
docker compose exec -T flight-b curl -fsS http://127.0.0.1:8080/ready && echo " FLIGHT-B READY"

# 查看最近启动日志
docker compose logs --tail=40 flight-a flight-b
```

**通过标准**：
1. `docker compose ps` 中 `flight-a`、`flight-b` 状态均为 `Up (healthy)`；
2. 两个副本 `/ready` 均返回 HTTP `200`；
3. 启动日志可见 `verify-only catalog schema verified` 与 `Server ready`，零报错与重启。

> **下一步**：如为全新部署，请转公共总册第 3 章配置监控告警后上线；如需从旧版 C++ 平滑迁移，请回到 [公共总册](./DEPLOYMENT_AND_MIGRATION_MANUAL.md) 第 2 章按 Step 0~7 执行迁移。

---

## 第 4 章　配置变更、逐台滚动重建与镜像回退

### 4.1 逐台滚动重建（如迁移 Step 5 锁死管理权限）

修改 `.env`（例如将 `ADMIN_RESTRICT_TO_MANAGED_ACTIONS` 改为 `true`，或切换 `FLIGHT_IMAGE` 到新版本）后，**务必逐台重建**，保持至少 1 个副本始终在线：

```bash
cd /opt/flight-sql-pkg/docker-compose

# 1. 先重建 flight-a，等其完全就绪后再操作 flight-b
docker compose up -d --no-deps --force-recreate flight-a
docker compose exec -T flight-a curl -fsS http://127.0.0.1:8080/ready && echo " FLIGHT-A READY"

# 2. 再重建 flight-b 并核验就绪
docker compose up -d --no-deps --force-recreate flight-b
docker compose exec -T flight-b curl -fsS http://127.0.0.1:8080/ready && echo " FLIGHT-B READY"
```

### 4.2 镜像版本回退

如需回退上一稳定镜像版本：将 `.env` 中 `FLIGHT_IMAGE` 改回上一不可变版本号（如 `flight-sql-server:v2.0.1-rust-v2.0.3`），按第 4.1 节顺序逐台重建 `flight-a`、`flight-b` 并确认 `/ready` 返回 `200`。
