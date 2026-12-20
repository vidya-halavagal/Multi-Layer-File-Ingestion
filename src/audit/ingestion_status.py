"""Audit lifecycle statuses for ingested files."""

from enum import Enum

class IngestionStatus(str, Enum):
    """Allowed status labels for a file in the ingested_files table."""
    
    PROCESSING = "PROCESSING"
    LOADED = "LOADED"
    REJECTED = "REJECTED"
    FAILED = "FAILED"