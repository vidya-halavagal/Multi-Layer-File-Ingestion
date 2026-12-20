"""Database configuration: YAML settings plus MySQL credentials from the environment."""

import os
from typing import Any


def get_database_settings(config: dict[str, Any]) -> dict[str, str | int]:
    """
    Read and validate MySQL and Spark JDBC settings from YAML config and env vars.

    Args:
        config: Application configuration loaded from YAML.

    Returns:
        Dictionary with host, port, user, password, database, url and driver.

    Raises:
        TypeError: If the database section is missing or not a dictionary.
        ValueError: If a setting is invalid or a credential is missing.
    """
    # Extract the database section.
    db = config.get("database")
    if not isinstance(db, dict):
        raise TypeError("Invalid or missing 'database' dictionary in config")

    # Validate required text settings.
    for key in ("host", "database_name", "driver"):
        value = db.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Invalid or missing database setting: '{key}'")

    # Validate port. Booleans are rejected because bool is a subclass of int.
    port = db.get("port")
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
        raise ValueError("database 'port' must be an integer between 1 and 65535")

    # Read credentials from the environment and name any that are missing.
    missing = [
        name for name in ("MYSQL_USER", "MYSQL_PASSWORD")
        if not os.environ.get(name)
    ]
    if missing:
        raise ValueError(f"Missing environment variables: {', '.join(missing)}")

    # Remove accidental spaces around the text settings.
    host = db["host"].strip()
    database = db["database_name"].strip()
    driver = db["driver"].strip()

    return {
        "host": host,
        "port": port,
        "user": os.environ["MYSQL_USER"],
        "password": os.environ["MYSQL_PASSWORD"],
        "database": database,
        "url": f"jdbc:mysql://{host}:{port}/{database}",
        "driver": driver,
    }
