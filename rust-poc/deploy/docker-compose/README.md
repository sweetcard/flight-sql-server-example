# Docker 与 Compose

复制 .env.example 到 .env，权限设为 0600，填写同一组签名密钥、独立账号、共享目录 URL 和对象存储参数。生产用不可变镜像版本，控制网络入口并收紧 SANDBOX_ALLOWED_DIRECTORIES。先按裸机说明准备外部 OceanBase 及 migrations/catalog_v2_schema.sql。不要为副本指定共享 DuckDB 文件。配置目录只存可挂载的证书，勿包含 .env。

执行 docker compose config --quiet 后用 docker compose up -d 启动两实例。使用 docker compose --profile lb up -d 同时启用 TCP 入口。用 docker compose ps 核对两个 /ready 检查。每个容器独立限制内存与落盘卷。自定义 DUCKDB_TEMP_DIRECTORY 时须确保卷归镜像内 flight 用户可写。直接使用 Docker 时可用 docker run --env-file .env 并指定相同的资源上限、只读配置目录挂载和端口映射。

Nginx 使用 stream 模块，镜像需要内置该模块与 envsubst。源 IP 一致性哈希可保持连接亲和。NAT 后多个客户端可能落在同一实例，后端地址变更后需重新加载 Nginx。事务及预编译句柄应保持原连接，故障切换时重新建连和准备语句。默认端口仅发布到回环地址，外部服务使用受信网络或 TLS 网关。

## 旧目录切换到 `verify-only`

DBA 先备份并在隔离副本演练。停写后核对字段、完整唯一索引和历史名称冲突。建表脚本不会修改已有表。对排序规则不符的旧表执行以下转换，预留重建空间和维护窗口。

```sql
ALTER TABLE engine_catalog_views CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
ALTER TABLE engine_catalog_column_comments CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
```

在受控维护窗口用单个 `auto` 实例补齐空的 `canonical_key` 并校正分配水位。手工迁移时仅将视图名中的 ASCII 大写字母转小写，先消解重名，再回填键。分配表落后时插入历史最高版本作为种子，计入已删除记录及旧序列表的高水位。仅提高 AUTO_INCREMENT 不会补齐分配记录。

```sql
SELECT COUNT(*) AS missing_keys FROM engine_catalog_views WHERE deleted = 0 AND canonical_key IS NULL;
SELECT COALESCE(MAX(rev), 0) AS allocated,
       (SELECT COALESCE(MAX(revision), 0) FROM engine_catalog_views) AS required_rev
FROM engine_catalog_rev_alloc;
```

确认 `missing_keys = 0` 且 `allocated >= required_rev` 后再启用 `verify-only` 并检查 `/ready`。该模式只校验，不执行修复。

## Wave 2 发布与回退

停写并备份后，在隔离副本演练迁移。按 migrations/catalog_v2_schema.sql 增补四列和 engine_catalog_publish_receipts，OceanBase 4.2.5 必须执行 `ALTER TABLE engine_catalog_rev_alloc AUTO_INCREMENT_MODE = 'ORDER'`。MySQL 8 跳过这句。用一个 auto 实例回填活跃视图的规范定义摘要，确认空摘要为零，再分批切换 verify-only。回执至少保留 90 天，服务不自动清理。

ADMIN_PORT 默认 0，三个 /admin/v1/ 接口复用健康端口。独立端口不可与健康或 Flight 端口重合。ADMIN_HOSTNAME 默认空，独立监听时跟随 FLIGHT_HOSTNAME。仅向受信网络开放，入口启用 TLS，探针路径无需鉴权。ADMIN_RESTRICT_TO_MANAGED_ACTIONS 默认 false。开启后管理员可握手和调用发布、查回执、摘除孤儿接口，禁止走 Flight SQL 写入或查询。管理写入须使用多实例模式。对象存储默认 HTTPS，服务端须要求 TLS 1.2 以上，隔离 HTTP 评估环境显式设 S3_USE_SSL=false。

先执行 docker compose config --quiet，再分别对 flight-a 和 flight-b 执行 docker compose up -d --no-deps。回退时恢复原 FLIGHT_IMAGE 与环境文件，逐个重建。管理端口默认只供容器网络使用，按需单独映射至受保护网卡。 以 /ready 为准切流。FSQ6 与旧票据不互通，先排空旧连接，客户端重建预编译句柄。回退保留新增列和回执，暂停受控发布，旧版本期间禁止改写受管定义，重新升级前核验摘要。
