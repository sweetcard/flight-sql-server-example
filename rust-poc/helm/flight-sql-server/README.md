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

## Wave 2 发布与回退

停写并备份后，在隔离副本演练迁移。按 migrations/catalog_v2_schema.sql 增补四列和 engine_catalog_publish_receipts，OceanBase 4.2.5 必须执行 `ALTER TABLE engine_catalog_rev_alloc AUTO_INCREMENT_MODE = 'ORDER'`。MySQL 8 跳过这句。用一个 auto 实例回填活跃视图的规范定义摘要，确认空摘要为零，再分批切换 verify-only。回执至少保留 90 天，服务不自动清理。

ADMIN_PORT 默认 0，三个 /admin/v1/ 接口复用健康端口。独立端口不可与健康或 Flight 端口重合。ADMIN_HOSTNAME 默认空，独立监听时跟随 FLIGHT_HOSTNAME。仅向受信网络开放，入口启用 TLS，探针路径无需鉴权。ADMIN_RESTRICT_TO_MANAGED_ACTIONS 默认 false。开启后管理员可握手和调用发布、查回执、摘除孤儿接口，禁止走 Flight SQL 写入或查询。管理写入须使用多实例模式。对象存储默认 HTTPS，服务端须要求 TLS 1.2 以上，隔离 HTTP 评估环境显式设 S3_USE_SSL=false。

通过 config.adminPort、config.adminHostname、config.adminRestrictToManagedActions 传值。用 helm template 核对后 helm upgrade，失败用 helm rollback 恢复原版本。独立端口只在 Pod 声明，按需另设内网 Service 和访问策略。 以 /ready 为准切流。FSQ6 与旧票据不互通，先排空旧连接，客户端重建预编译句柄。回退保留新增列和回执，暂停受控发布，旧版本期间禁止改写受管定义，重新升级前核验摘要。
