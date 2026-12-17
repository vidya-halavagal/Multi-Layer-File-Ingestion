"""Build the queue of files to process in one polling round."""

import os

from src.discovery.file_scanner import fetch_target_files

def build_file_queue(
    leftover_files: list[str],
    target_dir: str,
) -> list[str]:
    """Build the list of files to process in this round.

    Args:
        leftover_files: File names not finished in the last round.
        target_dir: Folder where new files arrive.

    Returns:
        File names with no repeats. Leftover files come first.
    """
    # Start with the leftover files and remove repeats, keeping the order.
    file_queue = list(dict.fromkeys(leftover_files))

    # Remember which file names are already in the queue.
    queued_files = set(file_queue)

    # Get the file names currently in the folder.
    scanned_files = fetch_target_files(target_dir)

    # Add only the file names that are not in the queue yet.
    for file_name in scanned_files:
        if file_name not in queued_files:
            file_queue.append(file_name)
            queued_files.add(file_name)

    return file_queue