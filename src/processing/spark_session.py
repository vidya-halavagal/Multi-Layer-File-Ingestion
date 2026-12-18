"""SparkSession initialization utility with MySQL JDBC support."""

from pyspark.sql import SparkSession


def create_spark_session(
    app_name: str = "file_ingestion",
    jdbc_package: str = "com.mysql:mysql-connector-j:9.4.0",
    master: str = "local[*]",
) -> SparkSession:
    """Start a Spark session that can talk to MySQL, or reuse a running one.

    Args:
        app_name: Name shown for this application in Spark.
        jdbc_package: Maven address of the MySQL JDBC driver, which Spark
            downloads once, e.g. "com.mysql:mysql-connector-j:9.4.0".
        master: Where Spark runs. Defaults to local, using all CPU cores.

    Returns:
        The active SparkSession, ready to read from and write to MySQL.
    """
    # Create or reuse a local SparkSession with the MySQL JDBC driver loaded
    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.jars.packages", jdbc_package)
        .getOrCreate()
    )