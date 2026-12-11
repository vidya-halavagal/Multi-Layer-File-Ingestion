from typing import Any
from pyspark.sql import DataFrame


def write_dataframe_to_mysql(
    df: DataFrame,
    db_settings: dict[str, Any],
    table_name: str,
) -> None:
    """Append a Spark DataFrame to a MySQL table using JDBC.

    Args:
        df: Validated Spark DataFrame to write.
        db_settings: Database settings dictionary containing url, user, password, and driver.
        table_name: Destination MySQL table name.
    """
    # Extract JDBC URL and connection properties from settings
    url = db_settings["url"]
    properties = {
        "user": db_settings["user"],
        "password": db_settings["password"],
        "driver": db_settings["driver"],
    }

    # Append DataFrame records into the target MySQL table
    df.write.jdbc(url=url, table=table_name, mode="append", properties=properties)