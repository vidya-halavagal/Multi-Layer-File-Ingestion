"""SQL statements for the ingested_files audit table.

Each constant is plain SQL text with %s placeholders. Nothing is run here;
AuditRepository (src/audit/audit_repository.py) executes them with parameters
in the order listed in the comment above each statement.

Update statements carry a guard (AND status = %s, with PROCESSING), so a row
that already left PROCESSING is never overwritten. A guarded update that
matches nothing touches 0 rows, so the audit layer checks the row count.
"""

# ---------------------------------------------------------------------------
# Lookups
# ---------------------------------------------------------------------------

# Params: file_name, file_hash, status (LOADED)
# Only LOADED counts as a duplicate, so a file stuck in PROCESSING can be retried.
CHECK_DUPLICATE = """
    SELECT 1
    FROM ingested_files
    WHERE file_name = %s
      AND file_hash = %s
      AND status = %s
    LIMIT 1
"""

# Params: file_name
# Returns columns in this order: audit_id, file_hash, version, retry_count, status
# Oldest attempt first, so the last row is the latest attempt.
GET_FILE_HISTORY = """
    SELECT audit_id,
           file_hash,
           version,
           retry_count,
           status
    FROM ingested_files
    WHERE file_name = %s
    ORDER BY audit_id ASC
"""

# ---------------------------------------------------------------------------
# Inserts
# ---------------------------------------------------------------------------

# Params: file_name, file_hash, feed_name, version, status (PROCESSING), retry_count
INSERT_PROCESSING = """
    INSERT INTO ingested_files (
        file_name,
        file_hash,
        feed_name,
        version,
        status,
        retry_count
    )
    VALUES (%s, %s, %s, %s, %s, %s)
"""

# Params: file_name, file_hash, feed_name, version, status (REJECTED), reason, retry_count
# Used when a file is rejected before it ever reaches PROCESSING
# (invalid name or duplicate).
INSERT_REJECTED = """
    INSERT INTO ingested_files (
        file_name,
        file_hash,
        feed_name,
        version,
        status,
        reason,
        retry_count,
        processed_at
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
"""

# ---------------------------------------------------------------------------
# Updates (guarded: only rows still in PROCESSING are changed)
# ---------------------------------------------------------------------------

# Params: new_status (LOADED), row_count, audit_id, current_status (PROCESSING)
MARK_LOADED = """
    UPDATE ingested_files
    SET status = %s,
        row_count = %s,
        processed_at = NOW()
    WHERE audit_id = %s
      AND status = %s
"""

# Params: new_status (REJECTED), reason, audit_id, current_status (PROCESSING)
MARK_REJECTED = """
    UPDATE ingested_files
    SET status = %s,
        reason = %s,
        processed_at = NOW()
    WHERE audit_id = %s
      AND status = %s
"""

# Params: new_status (FAILED), reason, audit_id, current_status (PROCESSING)
MARK_FAILED = """
    UPDATE ingested_files
    SET status = %s,
        reason = %s,
        processed_at = NOW()
    WHERE audit_id = %s
      AND status = %s
"""

# Params: new_status (FAILED), current_status (PROCESSING), timeout in minutes
# Sweeps every row stuck in PROCESSING for longer than the timeout.
MARK_STUCK_FAILED = """
    UPDATE ingested_files
    SET status = %s,
        reason = 'Processing timeout exceeded',
        processed_at = NOW()
    WHERE status = %s
      AND started_at < NOW() - INTERVAL %s MINUTE
"""
