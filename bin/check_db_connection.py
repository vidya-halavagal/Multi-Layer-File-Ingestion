"""Check that the project can connect to MySQL.

It loads the MySQL login from .env and the settings from the YAML file,
opens a connection, runs a tiny query, and prints the result.

Run from the project root:
    python bin/check_db_connection.py

Exit code 0 means the connection works. Exit code 1 means it failed.
"""

from pathlib import Path
import sys

from dotenv import load_dotenv

# The script lives in bin/, so the project root is one level up
PROJECT_ROOT = Path(__file__).resolve().parent.parent
# Add the project root to the import path so Python can find the src package
sys.path.append(str(PROJECT_ROOT))

# These imports must come after sys.path is set, so the linter check is off
from src.config.config_reader import load_yaml_config  # noqa: E402
from src.config.database_config import get_database_settings  # noqa: E402
from src.database.connection import open_connection  # noqa: E402


def main() -> None:
    """Open a MySQL connection, run SELECT 1, and report success or failure."""
    # Start with no connection, so the finally block is safe if opening fails
    conn = None
    try:
        # Read MYSQL_USER and MYSQL_PASSWORD from the .env file
        load_dotenv(PROJECT_ROOT / ".env")

        # Read the YAML settings file
        yaml_file = PROJECT_ROOT / "config" / "ingestion_config.yaml"
        config = load_yaml_config(yaml_file=yaml_file)

        # Build the database settings (host, port, user, password, url, driver)
        database_settings = get_database_settings(config=config)

        # Open the connection
        conn = open_connection(database_settings=database_settings)

        # Run a tiny real query to prove MySQL answers
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        cursor.fetchone()
        cursor.close()

        print("Database connection successful!")
    except Exception as error:
        # Show a short, clear message and stop with a failure code
        print(f"Database connection failed: {error}")
        sys.exit(1)
    finally:
        # Always close the connection if it was opened
        if conn and conn.is_connected():
            conn.close()


if __name__ == "__main__":
    main()
