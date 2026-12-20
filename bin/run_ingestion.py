"""Start the file ingestion pipeline for one feed and keep it running.

Setup runs once: arguments, environment, config, logging, feed settings,
database settings, audit repository, Spark and the poll scheduler. Then a loop
runs one round every polling interval. Each round gets a fresh time budget and
receives the files the last round did not reach.

Run from anywhere (the feed name is required):
    python bin/run_ingestion.py --feed customers

Stop it with Ctrl+C. Spark is stopped before the program ends.
"""

import argparse
import logging
import os
from pathlib import Path
import sys

from dotenv import load_dotenv

# The script lives in bin/, so the project root is one level up
PROJECT_ROOT = Path(__file__).resolve().parent.parent
# Add the project root to the import path so Python can find the src package
sys.path.append(str(PROJECT_ROOT))

# These imports must come after sys.path is set, so the linter check is off
from src.audit.audit_repository import AuditRepository  # noqa: E402
from src.config.config_reader import (  # noqa: E402
    get_polling_settings,
    load_feed_config,
    load_yaml_config,
)
from src.config.database_config import get_database_settings  # noqa: E402
from src.config.logging_config import setup_logging  # noqa: E402
from src.orchestration.round_runner import run_pipeline_round  # noqa: E402
from src.processing.spark_session import create_spark_session  # noqa: E402
from src.scheduling.poll_scheduler import PollScheduler  # noqa: E402
from src.scheduling.time_budget import TimeBudget  # noqa: E402

logger = logging.getLogger(__name__)


def parse_arguments() -> argparse.Namespace:
    """Read the command line options.

    Returns:
        The parsed options. args.feed holds the feed name.
    """
    parser = argparse.ArgumentParser(
        description="Run the ingestion pipeline for one feed"
    )
    parser.add_argument(
        "--feed",
        required=True,
        help="Feed to run, like customers or orders",
    )
    return parser.parse_args()


def stop_spark_quietly(spark) -> None:
    """Stop Spark without noisy errors, even if the Java side is already gone.

    On Windows, Ctrl+C also reaches the Java process, so it may be closed
    before Python asks it to stop. py4j then prints long connection errors.
    They are harmless, so they are hidden while Spark is stopping.

    Args:
        spark: The Spark session to stop.
    """
    # Hide all messages up to ERROR level while Spark shuts down
    logging.disable(logging.ERROR)
    try:
        spark.stop()
    except Exception:
        # The Java side was already closed, so there is nothing left to stop
        pass
    finally:
        # Show log messages again
        logging.disable(logging.NOTSET)


def main() -> None:
    """Set everything up once, then run one ingestion round per poll."""
    # Read the feed name typed in the terminal; stops here if it is missing
    args = parse_arguments()

    # Folders in the YAML are relative, so always work from the project root
    os.chdir(PROJECT_ROOT)

    # Read MYSQL_USER and MYSQL_PASSWORD from the .env file
    load_dotenv(PROJECT_ROOT / ".env")

    # Read the YAML settings file
    config = load_yaml_config(PROJECT_ROOT / "config" / "ingestion_config.yaml")

    # Start logging to the screen and to logs/pipeline.log
    setup_logging(PROJECT_ROOT / "logs" / "pipeline.log")

    # Load the settings of the chosen feed; stops here if the yaml is missing
    feed = load_feed_config(args.feed)
    logger.info("Running feed: %s", feed["feed_name"])

    # Read the polling settings (checks that the budget is below the interval)
    polling_settings = get_polling_settings(config)

    # Build the database settings (host, port, user, password, url, driver)
    database_settings = get_database_settings(config=config)

    # Audit table access, used by every round
    audit_repository = AuditRepository(database_settings)

    # Start Spark once; it is reused by every round
    spark = create_spark_session(app_name="file_ingestion_pipeline")

    # The scheduler keeps a new round starting every interval
    scheduler = PollScheduler(interval_minutes=polling_settings["interval_minutes"])

    logger.info("Setup finished. Polling settings: %s", polling_settings)

    # Files the last round did not reach; they go first in the next round
    leftover_files: list[str] = []
    round_number = 0

    try:
        while True:
            round_number += 1
            logger.info("Round %d started", round_number)

            # A fresh time budget for every round
            time_budget = TimeBudget.from_settings(polling_settings)

            # One bad round (for example MySQL down) must not stop the program
            try:
                leftover_files = run_pipeline_round(
                    config,
                    feed,
                    audit_repository,
                    spark,
                    database_settings,
                    time_budget,
                    leftover_files,
                )
            except Exception:
                logger.exception(
                    "Round %d failed. Trying again at the next poll.", round_number
                )

            # Move to the next slot, then rest until it starts
            scheduler.schedule_next_run()
            scheduler.wait_until_next_run()

    except KeyboardInterrupt:
        # Ctrl+C: leave the loop and shut down safely
        logger.info("Shutdown signal received. Stopping safely.")

    finally:
        # Always stop Spark, even after an error
        stop_spark_quietly(spark)
        logger.info("Spark stopped. Pipeline ended.")


if __name__ == "__main__":
    main()
    # After Ctrl+C the Spark Java process can keep the window stuck, so write
    # the last log lines to disk and leave right away
    logging.shutdown()
    os._exit(0)
