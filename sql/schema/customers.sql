-- ============================================================
-- File Ingestion Application
-- Table       : customers
-- Purpose     : Store validated customer records extracted
--               from incoming customer files.
-- Database    : file_ingestion
-- Storage     : InnoDB
-- ============================================================

USE file_ingestion;

CREATE TABLE IF NOT EXISTS customers
(
    -- Surrogate primary key for each loaded record
    record_id BIGINT AUTO_INCREMENT,

    -- Foreign key linking back to the audit log attempt
    audit_id BIGINT NOT NULL,

    -- Business data columns from source files
    id INT NOT NULL,
    name VARCHAR(100) NOT NULL,
    address VARCHAR(255) NOT NULL,
    amount DOUBLE NOT NULL,

    -- Audit metadata
    loaded_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,

    -- Primary key
    CONSTRAINT pk_customers
        PRIMARY KEY (record_id),

    -- Foreign key constraint
    CONSTRAINT fk_customers_audit
        FOREIGN KEY (audit_id)
        REFERENCES ingested_files (audit_id)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,

    -- Data integrity constraints
    CONSTRAINT chk_customers_id
        CHECK (id > 0),

    CONSTRAINT chk_customers_amount
        CHECK (amount >= 0),

    -- Indexes for fast lookups
    INDEX idx_customers_audit_id (audit_id),
    INDEX idx_customers_id (id)

)
ENGINE = InnoDB

-- Purpose     : Store validated customer records extracted
--               from incoming customer files.    
COMMENT = 'Validated customer records linked to the audit_id of the file they came from';