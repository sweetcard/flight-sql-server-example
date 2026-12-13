# Flight SQL Helm

默认两个无状态副本，每个容器上限 6 GiB。先在目标库执行 migrations/catalog_v2_schema.sql。使用现有 Secret 时，以 FLIGHT_PASSWORD、SECRET_KEY、CATALOG_MYSQL_URL、ADMIN_PASSWORD、S3_ACCESS_KEY 和 S3_SECRET_KEY 为键，所有副本共用至少 32 字节的随机签名密钥。双账号需同时设置 config.adminUsername。设置 s3.endpoint、s3.urlStyle、s3.useSsl 和 config.sandboxAllowedDirectories。私有 CA 用 s3.caSecretName、s3.caSecretKey 和 s3.caCertPath 绑定。CA 变更后重启 Pod。

使用 helm upgrade --install flight . --set secrets.existingSecret=flight-runtime -f site.yaml 安装。生产覆盖 image.repository 和 image.tag，使用不可变版本。显式事务和预编译句柄需保持同一连接或配置四层亲和。持久化仅供单副本 standalone 使用。
