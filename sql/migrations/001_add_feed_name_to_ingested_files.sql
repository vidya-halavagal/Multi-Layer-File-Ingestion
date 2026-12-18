-- ============================================================
-- Migration   : 001
-- Purpose     : Record which feed each audited file belongs to.
-- Table       : ingested_files
-- Run once on an existing database. Old rows become 'customers'.
-- ============================================================

USE file_ingestion;

-- Add the column; the default fills the existing rows
ALTER TABLE ingested_files
    ADD COLUMN feed_name VARCHAR(50) NOT NULL DEFAULT 'customers'
    AFTER file_hash;

-- Remove the default so new rows must give their own feed name
ALTER TABLE ingested_files
    ALTER COLUMN feed_name DROP DEFAULT;