"""Logging setup for the ingestion pipeline.

Functions:
    setup_logging: Send log messages to a file and to the screen.
"""

import logging
from pathlib import Path


def setup_logging(log_file: str) -> None:
    """Configure global logging to save logs to a file and print on console.

    Call this once, from the program entry point (bin/run_ingestion.py or the
    Setup cell of a notebook). Other modules only use logging.getLogger(__name__).

    Args:
        log_file: Full path of the log file, for example PROJECT_ROOT / "logs" / "pipeline.log".
    """
    # Create the parent folder (e.g. 'logs/') if it does not exist yet
    Path(log_file).parent.mkdir(parents=True, exist_ok=True)

    # Set up global logging format and outputs (file + screen)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        handlers=[
            logging.FileHandler(log_file, encoding="utf-8"),  # Save logs permanently in the log file
            logging.StreamHandler(),                          # Print logs on console/notebook screen
        ],
        force=True,  # Replace earlier logging setup, so running the cell again works
    )
