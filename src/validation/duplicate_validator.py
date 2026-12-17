"""Check whether an incoming file was already loaded.

Functions:
    is_file_duplicate: Return True if this file name and content was already loaded.
"""

from src.audit.audit_repository import AuditRepository

def is_file_duplicate(
    audit_repository: "AuditRepository",
    file_name: str,
    file_hash: str,
) -> bool:
    """Return True if this file name and content hash was already loaded.

    Only a LOADED record counts as a duplicate, so a file left in
    PROCESSING or FAILED can still be retried.

    Args:
        audit_repository: Repository used to read the audit table.
        file_name: Name of the incoming file.
        file_hash: SHA-256 hash of the incoming file.

    Returns:
        True if the file is a duplicate, False if it is safe to process.
    """
    return audit_repository.is_already_loaded(file_name, file_hash)
