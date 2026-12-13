# Flight SQL Helm

默认两个无状态副本，每个容器上限 6 GiB。先在目标库执行 migrations/catalog_v2_schema.sql。使用现有 Secret 时，以 FLIGHT_PASSWORD、SECRET_KEY、CATALOG_MYSQL_URL、ADMIN_PASSWORD、S3_ACCESS_KEY 和 S3_SECRET_KEY 为键，所有副本共用至少 32 字节的随机签名密钥。双账号需同时设置 config.adminUsername。设置 s3.endpoint、s3.urlStyle、s3.useSsl 和 config.sandboxAllowedDirectories。私有 CA 用 s3.caSecretName、s3.caSecretKey 和 s3.caCertPath 绑定。CA 变更后重启 Pod。

使用 helm upgrade --install flight . --set secrets.existingSecret=flight-runtime -f site.yaml 安装。生产覆盖 image.repository 和 image.tag，使用不可变版本。显式事务和预编译句柄需保持同一连接或配置四层亲和。持久化仅供单副本 standalone 使用。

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
