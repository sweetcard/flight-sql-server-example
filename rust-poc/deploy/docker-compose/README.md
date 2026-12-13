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
