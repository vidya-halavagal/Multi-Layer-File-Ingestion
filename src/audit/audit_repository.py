"""Read and write the ingested_files audit table.

Classes:
    FileAttempt: One earlier attempt of a file name.
    AuditRepository: All audit reads and writes for file ingestion.

Every method opens its own connection, commits on success, rolls back on
error, and closes the connection. Updates only change a row that is still
PROCESSING, so a finished row is never changed again.

Status flow: PROCESSING -> LOADED, REJECTED or FAILED.
"""

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, NamedTuple

from mysql.connector.abstracts import MySQLCursorAbstract

from src.audit.ingestion_status import IngestionStatus
from src.database.connection import open_connection
from src.database.queries import (
    CHECK_DUPLICATE,
    GET_FILE_HISTORY,
    INSERT_PROCESSING,
    INSERT_REJECTED,
    MARK_FAILED,
    MARK_LOADED,
    MARK_REJECTED,
    MARK_STUCK_FAILED,
)


class FileAttempt(NamedTuple):
    """Represents one past file attempt row returned by GET_FILE_HISTORY."""

    audit_id: int       # Unique ID of the audit record
    file_hash: str      # SHA-256 fingerprint of the file content
    version: int        # File content version number (starts at 1)
    retry_count: int    # Number of retries for this version (starts at 0)
    status: str         # Last recorded status (PROCESSING, LOADED, REJECTED, FAILED)


class AuditRepository:
    """Handles all MySQL audit table operations for file ingestion."""

    def __init__(self, database_settings: dict[str, Any]) -> None:
        # Save DB connection settings for opening connections on demand
        self.database_settings = database_settings

    @contextmanager
    def _cursor(self) -> Iterator[MySQLCursorAbstract]:
        """Provide a safe DB cursor that commits on success and rolls back on error."""
        # Open a new MySQL connection
        conn = open_connection(self.database_settings)
        # Use buffered=True so unread results never block cursor closing
        cursor = conn.cursor(buffered=True)
        try:
            # Give the cursor to the caller to run SQL queries
            yield cursor
            # Save all changes permanently if no error happened
            conn.commit()
        except Exception:
            # Undo partial changes if any SQL error occurred
            conn.rollback()
            # Re-raise the error so the pipeline knows something failed
            raise
        finally:
            # Always close cursor and connection to prevent memory/connection leaks
            cursor.close()
            conn.close()

    def _run_query(
        self,
        query: str,
        params: tuple = (),
        fetch: str | None = None,
        return_last_id: bool = False,
    ) -> Any:
        """Run any SQL query and return fetched rows, inserted ID, or affected row count."""
        with self._cursor() as cursor:
            # Execute the parameterized SQL query safely
            cursor.execute(query, params)

            # Return a single row (tuple or None) for SELECT ... LIMIT 1
            if fetch == "one":
                return cursor.fetchone()
            # Return a list of all matching rows for multi-row SELECT queries
            if fetch == "all":
                return cursor.fetchall()
            # Return the newly generated AUTO_INCREMENT audit_id after an INSERT
            if return_last_id:
                return cursor.lastrowid
            # Default for UPDATE/INSERT: return how many rows were affected
            return cursor.rowcount

    def is_already_loaded(self, file_name: str, file_hash: str) -> bool:
        """Check if this exact file name and content hash was already LOADED."""
        # Look for an existing LOADED record with matching name and hash
        row = self._run_query(
            CHECK_DUPLICATE,
            (file_name, file_hash, IngestionStatus.LOADED.value),
            fetch="one",
        )
        # True means duplicate file; False means safe to proceed
        return row is not None

    def resolve_version_and_retry(
        self,
        file_name: str,
        file_hash: str,
    ) -> tuple[int, int]:
        """Calculate the (version, retry_count) pair for an incoming file."""
        # Fetch all past attempts for this file name and wrap each row in FileAttempt
        attempts = [
            FileAttempt(*row)
            for row in self._run_query(GET_FILE_HISTORY, (file_name,), fetch="all")
        ]

        # Case 1: Brand-new file name never seen before -> version 1, retry 0
        if not attempts:
            return 1, 0

        # Filter past attempts that have the exact same file content (hash)
        same_content = [attempt for attempt in attempts if attempt.file_hash == file_hash]

        # Case 2: Exact same content seen before
        if same_content:
            # Pick the most recent attempt for this content
            latest = same_content[-1]
            retry_count = latest.retry_count

            # Only increment retry_count if the previous attempt crashed/FAILED
            if latest.status == IngestionStatus.FAILED.value:
                retry_count += 1

            # Keep the same version number and return the updated retry count
            return latest.version, retry_count

        # Case 3: Same file name but new content -> bump highest version by 1, reset retry to 0
        return max(attempt.version for attempt in attempts) + 1, 0

    def log_file_processing(
        self,
        file_name: str,
        file_hash: str,
        feed_name: str,
        version: int,
        retry_count: int,
    ) -> int:
        """Insert a PROCESSING row before reading the file and return its audit_id."""
        return self._run_query(
            INSERT_PROCESSING,
            (
                file_name,
                file_hash,
                feed_name,
                version,
                IngestionStatus.PROCESSING.value,
                retry_count,
            ),
            # Request the new AUTO_INCREMENT audit_id so we can update this row later
            return_last_id=True,
        )

        
    def log_file_rejection(
        self,
        file_name: str,
        file_hash: str,
        feed_name: str,
        version: int,
        reason: str,
        retry_count: int = 0,
    ) -> None:
        """Insert a direct REJECTED row (used before PROCESSING starts, e.g., bad name or duplicate)."""
        self._run_query(
            INSERT_REJECTED,
            (
                file_name,
                file_hash,
                feed_name,
                version,
                IngestionStatus.REJECTED.value,
                reason,
                retry_count,
            ),
        )

    

    def mark_file_loaded(self, audit_id: int, row_count: int) -> bool:
        """Update a PROCESSING row to LOADED and record how many rows were saved."""
        updated_rows = self._run_query(
            MARK_LOADED,
            (
                IngestionStatus.LOADED.value,  # New status
                row_count,                       # Total records written to MySQL
                audit_id,                        # Target audit row ID
                IngestionStatus.PROCESSING.value # Safety guard: only update if currently PROCESSING
            ),
        )
        # Return True if exactly 1 row was updated
        return updated_rows == 1

    def mark_file_rejected(self, audit_id: int, reason: str) -> bool:
        """Update a PROCESSING row to REJECTED (e.g., invalid header or malformed Spark rows)."""
        updated_rows = self._run_query(
            MARK_REJECTED,
            (
                IngestionStatus.REJECTED.value,  # New status
                reason,                          # Why the file was rejected
                audit_id,                        # Target audit row ID
                IngestionStatus.PROCESSING.value # Safety guard: only update if currently PROCESSING
            ),
        )
        # Return True if exactly 1 row was updated
        return updated_rows == 1

    def mark_file_failed(self, audit_id: int, reason: str) -> bool:
        """Update a PROCESSING row to FAILED when a technical/system crash happens."""
        updated_rows = self._run_query(
            MARK_FAILED,
            (
                IngestionStatus.FAILED.value,    # New status
                reason,                          # Technical error message
                audit_id,                        # Target audit row ID
                IngestionStatus.PROCESSING.value # Safety guard: only update if currently PROCESSING
            ),
        )
        # Return True if exactly 1 row was updated
        return updated_rows == 1

    def mark_stuck_files_failed(self, timeout_minutes: int) -> int:
        """Mark stale PROCESSING rows older than timeout_minutes as FAILED so they can be retried."""
        # Returns the count of timed-out jobs reset to FAILED
        return self._run_query(
            MARK_STUCK_FAILED,
            (
                IngestionStatus.FAILED.value,     # New status
                IngestionStatus.PROCESSING.value, # Target rows currently stuck in PROCESSING
                timeout_minutes,                  # Cutoff age in minutes
            ),
        )