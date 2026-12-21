"""Control tables: which files have been loaded, and how far each step has read.

Both live as small delta tables under lake/_control so they survive restarts
and can be queried like any other table.
"""
from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from lakehouse.config import Config

FILE_LOG_SCHEMA = StructType([
    StructField("source", StringType()),
    StructField("file_name", StringType()),
    StructField("file_size", LongType()),
    StructField("row_count", LongType()),
    StructField("batch_id", StringType()),
    StructField("loaded_at", TimestampType()),
])

WATERMARK_SCHEMA = StructType([
    StructField("step", StringType()),
    StructField("value", TimestampType()),
    StructField("updated_at", TimestampType()),
])


def _ensure(spark: SparkSession, path: str, schema: StructType) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        spark.createDataFrame([], schema).write.format("delta").save(path)


def loaded_files(spark: SparkSession, cfg: Config, source: str) -> set[str]:
    path = cfg.table("_control", "file_log")
    _ensure(spark, path, FILE_LOG_SCHEMA)
    rows = spark.read.format("delta").load(path).where(F.col("source") == source).select("file_name").collect()
    return {r.file_name for r in rows}


def log_file(spark: SparkSession, cfg: Config, source: str, file_name: str,
             file_size: int, row_count: int, batch_id: str) -> None:
    path = cfg.table("_control", "file_log")
    _ensure(spark, path, FILE_LOG_SCHEMA)
    row = [(source, file_name, file_size, row_count, batch_id, datetime.now())]
    spark.createDataFrame(row, FILE_LOG_SCHEMA).write.format("delta").mode("append").save(path)


def get_watermark(spark: SparkSession, cfg: Config, step: str) -> datetime | None:
    path = cfg.table("_control", "watermark")
    _ensure(spark, path, WATERMARK_SCHEMA)
    row = spark.read.format("delta").load(path).where(F.col("step") == step).first()
    return row.value if row else None


def set_watermark(spark: SparkSession, cfg: Config, step: str, value: datetime) -> None:
    path = cfg.table("_control", "watermark")
    _ensure(spark, path, WATERMARK_SCHEMA)
    update = spark.createDataFrame([(step, value, datetime.now())], WATERMARK_SCHEMA)
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(update.alias("s"), "t.step = s.step")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def read_since(spark: SparkSession, path: str, column: str, watermark: datetime | None):
    """Rows of a delta table newer than the watermark (all rows on the first run)."""
    df = spark.read.format("delta").load(path)
    if watermark is not None:
        df = df.where(F.col(column) > F.lit(watermark))
    return df
