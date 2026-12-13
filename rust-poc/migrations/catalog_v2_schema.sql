-- Wave 2 旧库停写并备份。按 information_schema.COLUMNS 仅执行缺列项
-- ALTER TABLE engine_catalog_views ADD COLUMN publish_gen BIGINT NOT NULL DEFAULT 0
-- ALTER TABLE engine_catalog_views ADD COLUMN definition_digest VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL
-- ALTER TABLE engine_catalog_views ADD COLUMN manifest_digest VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL
-- ALTER TABLE engine_catalog_views ADD COLUMN allowed_manifest_uris MEDIUMTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL
-- 执行下方 CREATE TABLE IF NOT EXISTS engine_catalog_publish_receipts 完整建表语句，回执至少保留 90 天
-- OceanBase 4.2.5 必执行下句，MySQL 8 跳过
-- ALTER TABLE engine_catalog_rev_alloc AUTO_INCREMENT_MODE = 'ORDER'
-- SHOW CREATE TABLE engine_catalog_rev_alloc
-- 单副本 auto 冷启按 duckdb_views().sql 规范化后以 Rust SHA-256 回填，勿直接散列旧 SQL 文本
-- SELECT COUNT(*) FROM engine_catalog_views WHERE deleted=0 AND definition_digest IS NULL
-- SHOW INDEX FROM engine_catalog_publish_receipts
-- DBA 旧库升级前先备份、隔离演练、停写，按需单独执行以下转换
-- ALTER TABLE engine_catalog_views CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin
-- ALTER TABLE engine_catalog_column_comments CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_bin
-- 先消解重名，仅折叠 ASCII 大写字母，补齐 canonical_key，核对完整唯一索引
-- 用 auto 或手工补齐 rev_alloc 种子，覆盖含删除行的最高版本及旧序列表水位
-- 以下结果须满足 missing_keys = 0 且 allocated >= required_rev，再切 verify-only
-- SELECT COUNT(*) AS missing_keys FROM engine_catalog_views WHERE deleted = 0 AND canonical_key IS NULL
-- SELECT COALESCE(MAX(rev), 0) AS allocated,
--        (SELECT COALESCE(MAX(revision), 0) FROM engine_catalog_views) AS required_rev
-- FROM engine_catalog_rev_alloc
CREATE TABLE IF NOT EXISTS engine_catalog_rev_alloc (
    rev BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS engine_catalog_views (
    view_name VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    canonical_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    publish_gen BIGINT NOT NULL DEFAULT 0,
    definition_digest VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    manifest_digest VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    allowed_manifest_uris MEDIUMTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    view_sql LONGTEXT NOT NULL,
    view_comment TEXT NULL,
    depends_on_json TEXT NOT NULL,
    deleted TINYINT(1) NOT NULL DEFAULT 0,
    revision BIGINT NOT NULL,
    updated_by VARCHAR(64) NOT NULL DEFAULT '',
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    UNIQUE KEY uk_views_canonical_key (canonical_key),
    INDEX idx_views_revision (revision),
    INDEX idx_views_updated_at (updated_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS engine_catalog_column_comments (
    view_name VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    column_name VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    comment_text TEXT NULL,
    revision BIGINT NOT NULL,
    updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (view_name, column_name),
    INDEX idx_col_comments_revision (revision)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE IF NOT EXISTS engine_catalog_publish_receipts (
    request_id VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
    attempt_id VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    target_view_name VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    canonical_key VARCHAR(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    request_digest VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    status VARCHAR(32) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    committed_rev BIGINT NOT NULL,
    previous_rev BIGINT NOT NULL DEFAULT 0,
    previous_publish_gen BIGINT NOT NULL DEFAULT 0,
    new_publish_gen BIGINT NOT NULL DEFAULT 0,
    definition_digest VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    manifest_digest VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL,
    updated_by VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL DEFAULT '',
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_publish_receipts_target_digest (canonical_key, request_digest),
    INDEX idx_publish_receipts_created_at (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
