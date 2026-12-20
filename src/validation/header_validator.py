"""Validate the header (first line) of an incoming TXT file.

Functions:
    read_header_line: Read the first line of a file.
    has_valid_header: Compare a header line with the expected columns, in order.

The expected columns come from the configuration (see config_reader).
"""

def read_header_line(file_path: str) -> str:
    """Read and return the first line of a file.

    Args:
        file_path: Full path of the file to read.

    Returns:
        The first line with its surrounding whitespace and line ending removed.
    """
    with open(file_path, "r", encoding="utf-8") as file:
        return file.readline().strip()


def has_valid_header(
    header_line: str,
    expected_columns: list[str],
    delimiter: str = ",",
) -> bool:
    """Check whether a header contains the expected columns in order.

    Args:
        header_line: Header line read from the file.
        expected_columns: Expected column names in the required order.
        delimiter: Character separating header columns. Defaults to comma.

    Returns:
        True if the header columns match exactly; otherwise, False.

    Raises:
        ValueError: If the delimiter is an empty string.
    """
    if not delimiter:
        raise ValueError("delimiter must not be empty")

    actual_columns = [column.strip() for column in header_line.strip().split(delimiter)]
    return actual_columns == expected_columns