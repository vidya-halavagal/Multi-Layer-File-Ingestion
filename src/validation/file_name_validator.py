"""Validate incoming file names against the configured naming pattern.

Functions:
    is_valid_file_name: Check one file name against a compiled regex pattern.
    split_files: Separate a list of file names into valid and invalid lists.

The pattern is compiled once at startup (see config_reader) and passed in,
so this module holds no pattern of its own.
"""

import re

def is_valid_file_name(
    file_name: str,
    pattern: re.Pattern[str],
) -> bool:
    """Return True when the entire filename matches the compiled pattern.

    Args:
        file_name: Filename to validate, without its directory path.
        pattern: Compiled regular-expression pattern.

    Returns:
        True if the filename matches the pattern; otherwise, False.
    """
    return pattern.fullmatch(file_name) is not None


def split_files(
    file_names: list[str],
    pattern: re.Pattern[str],
) -> tuple[list[str], list[str]]:
    """Separate filenames into valid and invalid lists.

    Args:
        file_names: Filenames to validate.
        pattern: Compiled regular-expression pattern for valid filenames.

    Returns:
        A tuple containing (valid_files, invalid_files).
    """
    compiled_pattern = re.compile(pattern)

    valid_files: list[str] = []
    invalid_files: list[str] = []

    for file_name in file_names:
        if is_valid_file_name(file_name, compiled_pattern):
            valid_files.append(file_name)
        else:
            invalid_files.append(file_name)

    return valid_files, invalid_files