"""Compute the SHA-256 fingerprint of a file.

Functions:
    compute_file_hash: Hash a file in chunks and return the hex digest.

The hash is used together with the file name to detect duplicate files
and changed re-sends.
"""

import hashlib

def compute_file_hash(file_path: str, chunk_size: int = 8192) -> str:
    """Read a file in chunks and return its SHA-256 fingerprint.

    Args:
        file_path: Full path of the file to hash.
        chunk_size: Number of bytes read at a time. Defaults to 8192.

    Returns:
        The SHA-256 hash as a 64-character hexadecimal string.
    Raises:
    TypeError: If chunk_size is not an integer.
    ValueError: If chunk_size is not positive.
    """
    if isinstance(chunk_size, bool) or not isinstance(chunk_size, int):
        raise TypeError("chunk_size must be an integer")

    if chunk_size <= 0:
        raise ValueError("chunk_size must be a positive integer")

    hasher = hashlib.sha256()

    # Binary mode keeps the bytes exactly as stored, so the hash is stable.
    with open(file_path, "rb") as file:
        while True:
            chunk = file.read(chunk_size)
            if not chunk:
                break
            hasher.update(chunk)

    return hasher.hexdigest()

