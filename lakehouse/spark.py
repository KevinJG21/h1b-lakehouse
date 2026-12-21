from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

# SQL Server JDBC driver, pulled from Maven the first time Spark starts
MSSQL_JDBC = "com.microsoft.sqlserver:mssql-jdbc:13.6.3.jre11"


def get_spark(app_name: str = "h1b-lakehouse", with_jdbc: bool = True) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        # a laptop doesn't need 200 shuffle partitions
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    extra = [MSSQL_JDBC] if with_jdbc else []
    spark = configure_spark_with_delta_pip(builder, extra_packages=extra).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
