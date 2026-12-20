"""Spark file reader utility for loading delimited text files into DataFrames."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType


def read_file_to_dataframe(
    spark: SparkSession,
    file_path: str,
    schema: StructType,
    delimiter: str = ",",
) -> DataFrame:
    """Read a delimited text file into a Spark DataFrame in FAILFAST mode.

    Args:
        spark: Active Spark session.
        file_path: Full path of the file to read.
        schema: Column names and types the DataFrame must follow.
        delimiter: Character that separates the columns. Defaults to a comma.

    Returns:
        A DataFrame with one row per data line matching the given schema.
    """
    # Read delimited file strictly against schema; FAILFAST raises an error on bad rows
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("delimiter", delimiter)
        .option("mode", "FAILFAST")
        .schema(schema)
        .load(file_path)
    )