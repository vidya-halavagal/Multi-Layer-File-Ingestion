-- ============================================================
-- File Ingestion Application
-- Table       : orders
-- Purpose     : Store validated order records extracted
--               from incoming order files.
-- Database    : file_ingestion
-- Storage     : InnoDB
-- ============================================================

USE file_ingestion;

CREATE TABLE IF NOT EXISTS orders
(
    -- Surrogate primary key for each loaded record
    record_id BIGINT AUTO_INCREMENT,

    -- Foreign key linking back to the audit log attempt
    audit_id BIGINT NOT NULL,

    -- Business data columns from source files
    order_id INT NOT NULL,
    item VARCHAR(100) NOT NULL,
    price DOUBLE NOT NULL,

    -- Audit metadata
    loaded_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,

    -- Primary key
    CONSTRAINT pk_orders
        PRIMARY KEY (record_id),

    -- Foreign key constraint
    CONSTRAINT fk_orders_audit
        FOREIGN KEY (audit_id)
        REFERENCES ingested_files (audit_id)
        ON DELETE RESTRICT
        ON UPDATE CASCADE,

    -- Data integrity constraints
    CONSTRAINT chk_orders_order_id
        CHECK (order_id > 0),

    CONSTRAINT chk_orders_price
        CHECK (price >= 0),

    -- Indexes for fast lookups
    INDEX idx_orders_audit_id (audit_id),
    INDEX idx_orders_order_id (order_id)
)
ENGINE = InnoDB
COMMENT = 'Validated order records linked to the audit_id of the file they came from';