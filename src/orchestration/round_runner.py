"""Run one polling round: sweep stuck files, build the queue, process files."""

import logging
from typing import Any

from pyspark.sql import SparkSession

from src.audit.audit_repository import AuditRepository
from src.config.config_reader import get_file_name_pattern
from src.discovery.file_queue import build_file_queue
from src.orchestration.file_processor import process_file
from src.recovery.stuck_file_recovery import mark_stuck_files_as_failed
from src.scheduling.time_budget import TimeBudget
from src.validation.file_name_validator import split_files

logger = logging.getLogger(__name__)


def run_pipeline_round(
    config: dict[str, Any],
    feed: dict[str, Any],
    audit_repository: AuditRepository,
    spark: SparkSession,
    database_settings: dict[str, Any],
    time_budget: TimeBudget,
    leftover_files: list[str] | None = None,
) -> list[str]:
    """Run one polling round within the time budget and return the leftovers.

    Steps: mark stuck files as FAILED, build the queue (leftovers first),
    keep only the files of this feed, then process files one by one while
    time is left.

    Args:
        config: Config dict from load_yaml_config.
        feed: Feed config dict from load_feed_config.
        audit_repository: Repository used to write audit rows.
        spark: Active Spark session.
        database_settings: Dict from get_database_settings.
        time_budget: Fresh TimeBudget for this round.
        leftover_files: Files not finished in the last round.

    Returns:
        File names not processed because the time budget ran out.
    """
    # Give rows stuck in PROCESSING a retry by marking them FAILED
    timeout_minutes = config["polling"]["stuck_timeout_minutes"]
    mark_stuck_files_as_failed(audit_repository, timeout_minutes)

    # Leftover files first, then new files from the target folder
    target_dir = config["paths"]["target_directory"]
    queue = build_file_queue(leftover_files or [], target_dir)

    # Keep only files that belong to this feed; other files stay in the folder
    matching_files, other_files = split_files(queue, get_file_name_pattern(feed))
    queue = matching_files
    logger.info(
        "Round started. Files in queue: %d (skipped, other feeds: %d)",
        len(queue),
        len(other_files),
    )

    for index, file_name in enumerate(queue):
        # Stop when the time is used up; the rest wait for the next round
        if not time_budget.has_time_left():
            remaining = queue[index:]
            logger.info("Time budget used up. Leftover files: %d", len(remaining))
            return remaining

        # One bad file must not stop the whole round
        try:
            status = process_file(
                file_name, config, feed, spark, audit_repository, database_settings
            )
            logger.info("%s -> %s", file_name, status.value)
        except Exception:
            logger.exception("Unexpected error while processing %s", file_name)

    logger.info("Round finished. All queued files were handled.")
    return []
