"""Discover TXT files from the incoming directory for ingestion."""

import os

def fetch_target_files(target_dir: str) -> list[str]:
    """Fetch all files from the specified target directory.

    Args:
        target_dir: Path of the directory to scan.

    Returns:
        List of file names. Returns an empty list if no files exist.

    Raises:
        FileNotFoundError: If the target directory does not exist.
    """
    target_files = []

    # Check each item in the target directory.
    for file_name in os.listdir(target_dir):
        full_file_path = os.path.join(target_dir, file_name)

        # Add only files, not folders.
        if os.path.isfile(full_file_path) and file_name.lower().endswith((".txt",".csv")):
            target_files.append(file_name)

    return target_files