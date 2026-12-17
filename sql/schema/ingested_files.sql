-- ============================================================
-- File Ingestion Application
-- Table       : ingested_files
-- Purpose     : Maintain an audit history of every file
--               processing attempt, including retries,
--               duplicate arrivals and changed file versions.
-- Database    : file_ingestion
-- Storage     : InnoDB
-- ============================================================

USE file_ingestion;

CREATE TABLE IF NOT EXISTS ingested_files
(
    -- Unique identifier for each processing attempt
    audit_id BIGINT AUTO_INCREMENT,

    -- Source file identification
    file_name VARCHAR(255) NOT NULL,
    file_hash CHAR(64) NOT NULL,

    -- File version and processing status
    version INT NOT NULL,
    status VARCHAR(25) NOT NULL,

    -- Processing outcome details
    reason TEXT NULL,
    row_count INT NULL,

    -- Retry tracking for the file version
    retry_count INT NOT NULL DEFAULT 0,

    -- Processing timestamps
    started_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    processed_at DATETIME NULL,

    -- Primary key
    CONSTRAINT pk_ingested_files
        PRIMARY KEY (audit_id),

    -- Data integrity constraints
    CONSTRAINT chk_ingested_files_version
        CHECK (version >= 1),

    CONSTRAINT chk_ingested_files_retry_count
        CHECK (retry_count >= 0),

    -- Indexes for duplicate detection and recovery
    INDEX idx_ingested_files_name_hash (file_name, file_hash),
    INDEX idx_ingested_files_status_started (status, started_at)

)
ENGINE = InnoDB
COMMENT = 'Audit history of file ingestion processing attempts';