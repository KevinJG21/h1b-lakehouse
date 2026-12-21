"""Load gold into SQL Server.

Spark writes to stg.* tables over JDBC, then dw.usp_load_all merges staging
into the dw.* star schema in one transaction. The T-SQL lives in sql/.

Dimensions are small, so they're sent in full every time and MERGE only
changes what's different. The fact table is the big one, so only cases that
changed since the last warehouse load are sent (watermark on gold _updated_at).
"""
import logging
import re
from datetime import datetime

import pymssql
from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse import control
from lakehouse.config import ROOT, Config, sql_settings

log = logging.getLogger(__name__)

STEP = "warehouse"
SQL_DIR = ROOT / "sql"

EMPLOYER_COLUMNS = [
    "employer_sk", "employer_key", "employer_name", "employer_city", "employer_state", "employer_postal_code",
    "naics_code", "h1b_dependent", "willful_violator", "attr_hash", "valid_from", "valid_to", "is_current",
]


def connect(database: str | None = None, autocommit: bool = False):
    s = sql_settings()
    return pymssql.connect(server=s["host"], port=s["port"], user=s["user"], password=s["password"],
                           database=database or s["database"], autocommit=autocommit)


def split_batches(script: str) -> list[str]:
    """SQL Server scripts use GO between batches; drivers don't understand GO, so split on it."""
    return [b.strip() for b in re.split(r"^\s*GO\s*$", script, flags=re.MULTILINE | re.IGNORECASE) if b.strip()]


def init_database() -> None:
    db = sql_settings()["database"]
    with connect("master", autocommit=True) as conn:
        conn.cursor().execute(f"IF DB_ID('{db}') IS NULL CREATE DATABASE [{db}]")
    log.info("database %s ready", db)

    with connect(autocommit=True) as conn:
        cur = conn.cursor()
        for path in sorted(SQL_DIR.glob("*.sql")):
            for batch in split_batches(path.read_text()):
                cur.execute(batch)
            log.info("ran %s", path.name)


def jdbc_url() -> str:
    s = sql_settings()
    return (f"jdbc:sqlserver://{s['host']}:{s['port']};databaseName={s['database']};"
            "encrypt=true;trustServerCertificate=true;useBulkCopyForBatchInsert=true")


def write_staging(df: DataFrame, table: str) -> None:
    s = sql_settings()
    (
        df.write.format("jdbc")
        .option("url", jdbc_url())
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver")
        .option("dbtable", table)
        .option("user", s["user"])
        .option("password", s["password"])
        # truncate instead of drop, so the table keeps the column types from 01_tables.sql
        .option("truncate", "true")
        .option("batchsize", 20_000)
        .mode("overwrite")
        .save()
    )


def run(spark: SparkSession, cfg: Config) -> list[tuple]:
    fact_path = cfg.table("gold", "fact_lca")
    if not DeltaTable.isDeltaTable(spark, fact_path):
        log.info("warehouse: gold is empty, nothing to load")
        return []

    watermark = control.get_watermark(spark, cfg, STEP)
    changed = control.read_since(spark, fact_path, "_updated_at", watermark)
    new_watermark = changed.agg(F.max("_updated_at")).first()[0]
    if new_watermark is None:
        log.info("warehouse: no gold changes since %s", watermark)
        return []

    gold = lambda name: spark.read.format("delta").load(cfg.table("gold", name))  # noqa: E731
    start = datetime.now()
    write_staging(gold("dim_state"), "stg.dim_state")
    write_staging(gold("dim_date"), "stg.dim_date")
    write_staging(gold("dim_occupation"), "stg.dim_occupation")
    write_staging(gold("dim_employer").select(*EMPLOYER_COLUMNS), "stg.dim_employer")
    write_staging(changed.drop("_updated_at"), "stg.fact_lca")
    log.info("warehouse: staging written in %.1fs", (datetime.now() - start).total_seconds())

    with connect() as conn:
        cur = conn.cursor()
        cur.execute("EXEC dw.usp_load_all")
        results = cur.fetchall()
        conn.commit()

    for table_name, inserted, updated in results:
        log.info("warehouse: %-15s inserted=%d updated=%d", table_name, inserted, updated)

    control.set_watermark(spark, cfg, STEP, new_watermark)
    return results
