from pyspark.sql import SparkSession


def get_spark_session(app_name: str = "LogisticsOperationsLakehouse") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
