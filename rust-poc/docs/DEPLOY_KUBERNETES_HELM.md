# 部署分册三：Kubernetes（Helm）部署手册

> **适用场景**：在 Kubernetes 集群中通过 Helm Chart 部署与治理 Rust v2 超算引擎多副本服务（支持 PDB 高可用保障、Secret 凭据注入、NetworkPolicy 隔离与版本一键回退）。
> **前置要求**：开始前请确认已具备目标集群 `kubectl` / `helm` 权限、内网私有镜像仓写权限，并已按 [公共总册](./DEPLOYMENT_AND_MIGRATION_MANUAL.md) 第 1 章准备好 4 个独立账号、`SECRET_KEY` 及共享目录库（`catalog_v2`）。

---

## 第 1 章　容器离线包解包与推送内网镜像仓

### 1.1 容器离线包相关目录

交付物文件名：`flight-sql-server-<VERSION>-linux-amd64-container.tar.gz`

| 目录 | 用途说明 |
|---|---|
| `image/` | 离线容器镜像 tar（导入后带不可变版本号标签） |
| `helm/flight-sql-server/` | Kubernetes Helm Chart（含 `values.yaml` 与全套模板） |
| `k8s/` | 基础 Kubernetes YAML 清单参考 |
| `migrations/` | `catalog_v2_schema.sql`（共享目录建表 SQL） |
| `tools/` | `migrate_db_to_catalog.py`（旧版 C++ 迁移与对账工具） |
| `docs/` | 公共总册、本分册、对外审阅版与高清插图 |

### 1.2 校验、解包并推送至内网私有镜像仓

```bash
# 替换为实际交付版本号与内网镜像仓地址
export VERSION="v2.0.1-rust-v2.0.4"
export REGISTRY="registry.internal.local/data-workshop"

cd "/opt/releases/${VERSION}"
sha256sum -c SHA256SUMS.txt

mkdir -p /opt/flight-sql-pkg
tar -xzf "flight-sql-server-${VERSION}-linux-amd64-container.tar.gz" -C /opt/flight-sql-pkg

# 导入并推送不可变版本镜像（严禁使用 :latest）
docker load -i "/opt/flight-sql-pkg/image/flight-sql-server-${VERSION}-linux-amd64.tar"
docker tag "flight-sql-server:${VERSION}" "${REGISTRY}/flight-sql-server:${VERSION}"
docker push "${REGISTRY}/flight-sql-server:${VERSION}"
```

> 若尚未初始化共享目录库，此时可将 `/opt/flight-sql-pkg/migrations/catalog_v2_schema.sql` 交给 DBA 按公共总册第 1.3 节建表。

---

## 第 2 章　创建命名空间、凭据 Secret 与 `values-prod.yaml`

### 2.1 创建命名空间与敏感凭据 Secret

**严禁将密码与密钥明文写进 `values-prod.yaml` 或提交到 Git 仓库**，一律通过 Kubernetes `Secret` 注入：

```bash
export NS="data-workshop"
kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -

# 1. 创建核心账号与密钥 Secret
kubectl -n "$NS" create secret generic flight-sql-secret \
  --from-literal=FLIGHT_PASSWORD='<普通只读密码>' \
  --from-literal=ADMIN_PASSWORD='<管理员密码>' \
  --from-literal=SECRET_KEY='<32字节以上随机密钥>' \
  --from-literal=CATALOG_MYSQL_URL='mysql://user%40tenant:pass@ob-host:2881/catalog_v2' \
  --from-literal=S3_ACCESS_KEY='<AK>' \
  --from-literal=S3_SECRET_KEY='<SK>'

# 2. 若对象存储使用内网私有 HTTPS CA 证书，创建 CA Secret（公网可信证书可跳过）
# kubectl -n "$NS" create secret generic s3-ca-secret --from-file=ca.crt=/path/to/ca.crt
```

### 2.2 准备生产覆盖配置 `values-prod.yaml`

复制模板后修改核心字段（所有键名与 Chart `values.yaml` 完全对应）：

```bash
cp /opt/flight-sql-pkg/helm/flight-sql-server/values.yaml /opt/flight-sql-pkg/values-prod.yaml
```

重点核对以下配置项（全量 59 项环境变量说明见公共总册附录 A）：

| `values-prod.yaml` 键路径 | 生产建议值 | 说明 |
|---|---|---|
| `replicaCount` | `2`（或更多） | 生产至少 2 副本，配合 `pdb.enabled: true` |
| `image.repository` / `image.tag` | 内网仓地址 / `v2.0.1-rust-v2.0.4` | 不可变版本号，严禁 `:latest` |
| `secrets.existingSecret` | `"flight-sql-secret"` | 引用第 2.1 节创建的 Secret |
| `config.runMode` / `config.databasePath` | `"multi-instance"` / `""` | 无状态多副本纯内存启动 |
| `config.username` / `config.adminUsername` | `"reader"` / `"operator"` | 普通与管理员用户名禁同名 |
| `config.adminRestrictToManagedActions` | 全新部署 `true` / 迁移期先 `false` | 迁移 Step 5 完成后改回 `true` 滚动更新 |
| `config.adminPort` | 推荐设独立管理端口（如 `8081`） | 禁与 `service.grpcPort`（31337）或 `healthPort`（8080）冲突 |
| `config.duckdbSandbox` | `true` | 锁定内核沙箱 |
| `config.sandboxAllowedDirectories` | `"s3://my-bucket/lake/"` | 收紧至最小业务前缀 |
| `config.duckdbMemoryLimit` / `config.duckdbThreads` | `"4GB"` / `"4"` | 配合 `resources.limits.memory: "6Gi"` |
| `catalog.schemaMode` | `"verify-only"` | 生产只校验结构，不建表不改表 |
| `s3.endpoint` / `s3.region` / `s3.useSsl` / `s3.urlStyle` | 按对象存储填写（`useSsl: true`） | 专有云 OSS 常见 `urlStyle: "vhost"` |
| `s3.caCertPath` / `s3.caSecretName` | `"/etc/ssl/certs/s3-ca.crt"` / `"s3-ca-secret"` | 使用私有 CA 时填写；Chart 自动只读挂载 |

---

## 第 3 章　安装发布、就绪验收与网络隔离

### 3.1 预检渲染与 Helm 发布

```bash
export NS="data-workshop"
export CHART="/opt/flight-sql-pkg/helm/flight-sql-server"
export VALUES="/opt/flight-sql-pkg/values-prod.yaml"

# 1. 校验 Chart 语法与模板渲染
helm lint "$CHART" -f "$VALUES"

# 2. 原子安装或升级（失败自动回退）
helm upgrade --install flight-sql "$CHART" \
  -n "$NS" -f "$VALUES" --atomic --wait

# 3. 确认 Deployment 与全部 Pod 就绪（Deployment 名与 release 名 flight-sql 一致）
kubectl -n "$NS" rollout status deployment/flight-sql
kubectl -n "$NS" get pods -l app=flight-sql -o wide
```

### 3.2 验证探针与网络隔离

```bash
export NS="data-workshop"
kubectl -n "$NS" logs -l app=flight-sql --tail=40
```

**通过标准**：
1. 全部 Pod 状态为 `Running` 且 `READY 1/1`，重启次数为 `0`；
2. 日志可见 `verify-only catalog schema verified` 与 `Server ready`；
3. **网络隔离检查**：
   - 业务查询入口（`:31337`）走支持 TCP 会话亲和的 Service / 四层负载均衡（不要用按单次 RPC 轮询的七层代理）；
   - **严禁将 `ADMIN_PORT` 或 `/admin/v1/*` 暴露至对外业务 Ingress**；配置 `NetworkPolicy` 限制管理端口仅允许发布服务 Pod 访问。

> **下一步**：如为全新部署，请转公共总册第 3 章配置监控告警后上线；如需从旧版 C++ 平滑迁移，请回到 [公共总册](./DEPLOYMENT_AND_MIGRATION_MANUAL.md) 第 2 章按 Step 0~7 执行迁移。

---

## 第 4 章　滚动配置变更与版本一键回退

### 4.1 滚动配置更新（如迁移 Step 5 锁死管理权限）

修改 `values-prod.yaml`（例如将 `config.adminRestrictToManagedActions` 改为 `true`，或更新 `image.tag`）后执行：

```bash
export NS="data-workshop"
export CHART="/opt/flight-sql-pkg/helm/flight-sql-server"
export VALUES="/opt/flight-sql-pkg/values-prod.yaml"

helm upgrade flight-sql "$CHART" -n "$NS" -f "$VALUES" --atomic --wait
kubectl -n "$NS" rollout status deployment/flight-sql
```

Chart 内置了 `checksum/config` 与 `checksum/secret` 注解，修改配置后会自动触发滚动替换，并受 `PodDisruptionBudget` 保护保证至少 1 个副本始终可用。

### 4.2 Helm 版本一键回退

```bash
export NS="data-workshop"

# 查看历史发布版本号
helm history flight-sql -n "$NS"

# 回退至指定历史 REVISION（例如 1）
export TARGET_REV=1
helm rollback flight-sql "$TARGET_REV" -n "$NS" --wait
kubectl -n "$NS" rollout status deployment/flight-sql
```
