# Docker 与 Compose

复制 .env.example 到 .env，权限设为 0600，填写同一组签名密钥、独立账号、共享目录 URL 和对象存储参数。生产用不可变镜像版本，控制网络入口并收紧 SANDBOX_ALLOWED_DIRECTORIES。先按裸机说明准备外部 OceanBase 及 migrations/catalog_v2_schema.sql。不要为副本指定共享 DuckDB 文件。配置目录只存可挂载的证书，勿包含 .env。

执行 docker compose config --quiet 后用 docker compose up -d 启动两实例。使用 docker compose --profile lb up -d 同时启用 TCP 入口。用 docker compose ps 核对两个 /ready 检查。每个容器独立限制内存与落盘卷。自定义 DUCKDB_TEMP_DIRECTORY 时须确保卷归镜像内 flight 用户可写。直接使用 Docker 时可用 docker run --env-file .env 并指定相同的资源上限、只读配置目录挂载和端口映射。

Nginx 使用 stream 模块，镜像需要内置该模块与 envsubst。源 IP 一致性哈希可保持连接亲和。NAT 后多个客户端可能落在同一实例，后端地址变更后需重新加载 Nginx。事务及预编译句柄应保持原连接，故障切换时重新建连和准备语句。默认端口仅发布到回环地址，外部服务使用受信网络或 TLS 网关。
