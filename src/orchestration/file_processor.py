"""Process one file through the ingestion steps, or reject it."""

import logging
import os
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit

from src.audit.audit_repository import AuditRepository
from src.audit.ingestion_status import IngestionStatus
from src.config.config_reader import (
    build_spark_schema,
    get_expected_columns,
    get_file_columns,
    get_file_name_pattern,
)
from src.database.table_writer import write_dataframe_to_mysql
from src.file_management.file_mover import move_file
from src.processing.file_reader import read_file_to_dataframe
from src.validation.duplicate_validator import is_file_duplicate
from src.validation.file_hasher import compute_file_hash
from src.validation.file_name_validator import is_valid_file_name
from src.validation.header_validator import has_valid_header, read_header_line

logger = logging.getLogger(__name__)


def get_short_error(error: Exception) -> str:
    """Return the root cause of an error as one short line.

    Spark and Java errors carry a very long stack trace. The real reason is
    on the last "Caused by:" line, so that line is used when it exists.

    Args:
        error: The exception that was raised.

    Returns:
        A one line reason, at most 500 characters.
    """
    lines = [line.strip() for line in str(error).splitlines() if line.strip()]
    causes = [line for line in lines if line.startswith("Caused by:")]

    if causes:
        reason = causes[-1].removeprefix("Caused by:").strip()
    elif lines:
        reason = lines[0]
    else:
        reason = type(error).__name__

    return reason[:500]


def reject_file(
    audit_repository: AuditRepository,
    file_name: str,
    source_dir: str,
    rejected_dir: str,
    file_hash: str,
    feed_name: str,
    reason: str,
    audit_id: int | None = None,
) -> None:
    """Reject a file: write the audit row, then move it to the rejected folder.

    Args:
        audit_repository: Repository used to write the audit row.
        file_name: Name of the file to reject.
        source_dir: Folder the file is in now.
        rejected_dir: Folder to move the file into.
        file_hash: SHA-256 hash of the file.
        feed_name: Name of the feed being processed.
        reason: Why the file is rejected.
        audit_id: Id of the PROCESSING row if one exists, otherwise None.
    """
    if audit_id is None:
        version, retry_count = audit_repository.resolve_version_and_retry(
            file_name, file_hash
        )
        audit_repository.log_file_rejection(
            file_name, file_hash, feed_name, version, reason, retry_count
        )
    else:
        audit_repository.mark_file_rejected(audit_id, reason)

    move_file(file_name, source_dir, rejected_dir)
    logger.warning("Rejected file %s: %s", file_name, reason)


def process_file(
    file_name: str,
    config: dict[str, Any],
    feed: dict[str, Any],
    spark: SparkSession,
    audit_repository: AuditRepository,
    database_settings: dict[str, Any],
) -> IngestionStatus:
    """Run one file through all steps and return its final status.

    Steps: hash, name check, duplicate check, retry check, PROCESSING row,
    header check, Spark read, MySQL write, LOADED row, move to processed.

    Args:
        file_name: Name of the file in the target folder.
        config: Common config dict from load_yaml_config.
        feed: Feed-specific config dict from load_feed_config.
        spark: Active Spark session.
        audit_repository: Repository used to write audit rows.
        database_settings: Dict from get_database_settings.

    Returns:
        LOADED, REJECTED or FAILED.
    """
    paths = config["paths"]
    source_dir = paths["target_directory"]
    processed_dir = paths["processed_directory"]
    rejected_dir = paths["rejected_directory"]
    file_path = os.path.join(source_dir, file_name)
    feed_name = feed["feed_name"]

    # Hash first, so every audit row has a real hash
    file_hash = compute_file_hash(file_path)

    # 1. Bad name (checked against feed pattern): reject
    if not is_valid_file_name(file_name, get_file_name_pattern(feed)):
        reject_file(
            audit_repository, file_name, source_dir, rejected_dir,
            file_hash, feed_name, "Invalid file name",
        )
        return IngestionStatus.REJECTED

    # Same name and same content already loaded: reject as duplicate
    if is_file_duplicate(audit_repository, file_name, file_hash):
        reject_file(
            audit_repository, file_name, source_dir, rejected_dir,
            file_hash, feed_name, "Duplicate file",
        )
        return IngestionStatus.REJECTED

    # Work out the version and how many times this file already failed
    version, retry_count = audit_repository.resolve_version_and_retry(
        file_name, file_hash
    )

    # Too many failed tries: reject
    if retry_count > config["retry"]["max_retries"]:
        reject_file(
            audit_repository, file_name, source_dir, rejected_dir,
            file_hash, feed_name, "Too many failures",
        )
        return IngestionStatus.REJECTED

    # Start the audit row as PROCESSING
    audit_id = audit_repository.log_file_processing(
        file_name, file_hash, feed_name, version, retry_count
    )

    dataframe = None
    try:
        # 2. Wrong columns (checked against feed columns and delimiter): reject
        header_line = read_header_line(file_path)
        if not has_valid_header(
            header_line, get_expected_columns(feed), feed["delimiter"]
        ):
            reject_file(
                audit_repository, file_name, source_dir, rejected_dir,
                file_hash, feed_name, "Invalid header", audit_id,
            )
            return IngestionStatus.REJECTED

        # 3. Spark read using feed schema and delimiter
        schema = build_spark_schema(get_file_columns(feed))
        dataframe = read_file_to_dataframe(
            spark, file_path, schema, feed["delimiter"]
        ).cache()
        try:
            row_count = dataframe.count()
        except Exception as error:
            if "malformed" not in str(error).lower():
                raise
            reject_file(
                audit_repository, file_name, source_dir, rejected_dir,
                file_hash, feed_name, "Malformed rows", audit_id,
            )
            return IngestionStatus.REJECTED

        # Add the audit_id column so every row points to its audit row
        dataframe = dataframe.withColumn("audit_id", lit(audit_id))

        # 4. Write the rows to the feed's MySQL target table
        write_dataframe_to_mysql(
            dataframe, database_settings, feed["target_table"]
        )

        # Mark LOADED, and warn if the row was no longer PROCESSING
        if not audit_repository.mark_file_loaded(audit_id, row_count):
            logger.warning("Audit row %s was no longer PROCESSING", audit_id)

        move_file(file_name, source_dir, processed_dir)
        logger.info("Loaded file %s (%s rows)", file_name, row_count)
        return IngestionStatus.LOADED

    except Exception as error:
        reason = get_short_error(error)
        logger.error("Failed to process file %s: %s", file_name, reason)
        logger.debug("Full error for %s", file_name, exc_info=True)
        audit_repository.mark_file_failed(audit_id, reason)
        return IngestionStatus.FAILED

    finally:
        if dataframe is not None:
            dataframe.unpersist()