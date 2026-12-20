"""Recover files that got stuck in PROCESSING.

Functions:
    mark_stuck_files_as_failed: Mark rows stuck in PROCESSING as FAILED so they can be retried.
"""

import logging
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    # Imported only for the type hint, so this module does not load the audit layer at run time.
    from src.audit.audit_repository import AuditRepository

logger = logging.getLogger(__name__)


def mark_stuck_files_as_failed(
    audit_repository: "AuditRepository",
    timeout_minutes: int,
) -> int:
    """Mark files stuck in PROCESSING longer than the timeout as FAILED.

    A FAILED file can be picked up again on a later poll. The timeout must be
    longer than the slowest normal file, otherwise a file that is still being
    processed would be marked as failed.

    Args:
        audit_repository: Repository used to update the audit table.
        timeout_minutes: Minutes in PROCESSING before a file counts as stuck.

    Returns:
        Number of files marked as FAILED.

    Raises:
        ValueError: If timeout_minutes is not a positive integer.
    """
    if (
        isinstance(timeout_minutes, bool)
        or not isinstance(timeout_minutes, int)
        or timeout_minutes <= 0
    ):
        raise ValueError("timeout_minutes must be a positive integer")

    failed_count = audit_repository.mark_stuck_files_failed(timeout_minutes)

    if failed_count:
        logger.warning(
            "Marked %d stuck file(s) as FAILED after %d minutes in PROCESSING",
            failed_count,
            timeout_minutes,
        )

    return failed_count
