"""Open connections to the MySQL database.

Functions:
    open_connection: Open a MySQL connection from the database settings.

The settings dict comes from get_database_settings in database_config.py.
"""

from typing import Any, cast

import mysql.connector
from mysql.connector.abstracts import MySQLConnectionAbstract

REQUIRED_KEYS = ("host", "port", "user", "password", "database")


def open_connection(database_settings: dict[str, Any]) -> MySQLConnectionAbstract:
    """Open a new MySQL connection.

    Only the keys in REQUIRED_KEYS are used; extra keys such as url and
    driver (needed by Spark) are ignored. The caller owns the connection
    and must close it.

    Args:
        database_settings: Dict from get_database_settings.

    Returns:
        An open MySQL connection.

    Raises:
        ValueError: If a required key is missing from database_settings.
        mysql.connector.Error: If the connection cannot be opened.
    """
    missing_keys = [key for key in REQUIRED_KEYS if key not in database_settings]
    if missing_keys:
        raise ValueError(
            f"Database settings are missing: {', '.join(missing_keys)}"
        )

    connection_params = {key: database_settings[key] for key in REQUIRED_KEYS}

    # Without pooling arguments, connect() returns a plain connection,
    # so the cast only tells the type checker what is already true.
    return cast(MySQLConnectionAbstract, mysql.connector.connect(**connection_params))
