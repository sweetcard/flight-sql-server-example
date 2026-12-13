# 裸机与虚拟机

创建非 root 的 flight 用户及同名组。安装二进制到系统 PATH，离线准备 DuckDB 同版本扩展。复制 .env.example 到系统配置目录的 flight-sql-server.env（系统级 %E 通常为 /etc），由 root 持有，权限 0600。填写账号密码、随机签名密钥及扩展目录。自定义用户、路径或资源上限可通过 systemctl edit 覆盖。每台主机准备独享的可写临时目录，磁盘容量大于 DUCKDB_MAX_TEMP_SIZE。

单机开发保持 RUN_MODE=standalone，清空 CATALOG_MYSQL_URL。默认内存库，重启清空。持久化时用独占的绝对 DATABASE_FILENAME，按需配置允许目录。服务启用 PrivateTmp，私有 CA 放在服务可读的持久目录中。开发若只需单账号请整行移除 ADMIN_USERNAME 和 ADMIN_PASSWORD。

多机生产先让 DBA 在选定的共享 OceanBase MySQL 租户数据库执行 migrations/catalog_v2_schema.sql。旧库升级需先在隔离副本以 auto 完成历史数据回填并核对索引。配置 RUN_MODE=multi-instance，保持 DATABASE_FILENAME 为空，设置相同的 CATALOG_MYSQL_URL、SECRET_KEY、S3 参数和最小目录前缀。只读目录校验选择 verify-only，管理写入另需目录表 DML 权限。按副本数乘以池上限核算数据库连接预算。

安装单元文件，执行 systemctl daemon-reload 和 systemctl enable --now flight-sql-server。检查 journalctl -u flight-sql-server 和各实例健康端口的 /ready 返回 200 后加入 Nginx stream 后端。参考相邻 docker-compose 目录的配置，将服务名和端口替换为实际地址。预编译句柄、事务期间保持连接与后端亲和。生产通过受保护网络或 TLS 入口提供服务。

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
