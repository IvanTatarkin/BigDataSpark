import os

from pyspark.sql import SparkSession


POSTGRES_JDBC_URL = (
    f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'localhost')}:"
    f"{os.getenv('POSTGRES_PORT', '5432')}/"
    f"{os.getenv('POSTGRES_DB', 'pet_shop')}"
)

CLICKHOUSE_JDBC_URL = (
    f"jdbc:clickhouse://{os.getenv('CLICKHOUSE_HOST', 'localhost')}:"
    f"{os.getenv('CLICKHOUSE_PORT', '8123')}/"
    f"{os.getenv('CLICKHOUSE_DB', 'marts')}"
)

POSTGRES_CONNECTION_PROPERTIES = {
    "user": os.getenv("POSTGRES_USER", "postgres"),
    "password": os.getenv("POSTGRES_PASSWORD", "postgres"),
    "driver": "org.postgresql.Driver",
}

CLICKHOUSE_CONNECTION_PROPERTIES = {
    "user": os.getenv("CLICKHOUSE_USER", "default"),
    "driver": "com.clickhouse.jdbc.ClickHouseDriver",
}

if os.getenv("CLICKHOUSE_PASSWORD"):
    CLICKHOUSE_CONNECTION_PROPERTIES["password"] = os.getenv("CLICKHOUSE_PASSWORD")


def create_spark_session(app_name: str) -> SparkSession:
    jars = ",".join(
        [
            "/opt/spark/custom-jars/postgresql-42.7.3.jar",
            "/opt/spark/custom-jars/clickhouse-jdbc-0.6.3-all.jar",
        ]
    )

    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.jars", jars)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
