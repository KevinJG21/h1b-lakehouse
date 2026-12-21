"""Bronze: land every new file as-is into a delta table.

No cleaning happens here on purpose. Every column is kept as text, plus three
columns that say where the row came from. If silver logic ever has a bug,
silver can be rebuilt from bronze without downloading anything again.
"""
import logging
import re
from datetime import date, datetime
from pathlib import Path
from typing import Iterator

import pandas as pd
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from python_calamine import CalamineWorkbook

from lakehouse import control
from lakehouse.config import Config, Source

log = logging.getLogger(__name__)

CHUNK_ROWS = 100_000  # a quarter can be 230k rows x 98 cols; don't hold a whole file in memory


def normalize_column(name: str) -> str:
    """'H-1B_DEPENDENT' -> 'h_1b_dependent'"""
    return re.sub(r"[^0-9a-z]+", "_", str(name).strip().lower()).strip("_")


def cell_to_text(value) -> str | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, float) and value.is_integer():
        # excel stores 07701 as 7701.0; silver pads zip codes back
        return str(int(value))
    return str(value).strip() or None


def read_xlsx_chunks(path: Path, chunk_rows: int = CHUNK_ROWS) -> Iterator[pd.DataFrame]:
    sheet = CalamineWorkbook.from_path(str(path)).get_sheet_by_index(0)
    rows = sheet.iter_rows()
    header = [normalize_column(h) for h in next(rows)]
    batch = []
    for row in rows:
        batch.append([cell_to_text(v) for v in row])
        if len(batch) == chunk_rows:
            yield pd.DataFrame(batch, columns=header)
            batch = []
    if batch:
        yield pd.DataFrame(batch, columns=header)


def read_csv_chunks(path: Path) -> Iterator[pd.DataFrame]:
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df.columns = [normalize_column(c) for c in df.columns]
    yield df.replace("", None)


def ingest_file(spark: SparkSession, cfg: Config, source: Source, path: Path) -> int:
    table = cfg.table("bronze", source.bronze_table)
    batch_id = f"{source.name}:{path.stem}"
    ingested_at = datetime.now()

    # if a previous run died halfway through this file, drop what it left behind
    if DeltaTable.isDeltaTable(spark, table):
        DeltaTable.forPath(spark, table).delete(F.col("_source_file") == path.name)

    reader = read_xlsx_chunks(path) if source.format == "xlsx" else read_csv_chunks(path)
    total = 0
    for chunk in reader:
        sdf = (
            spark.createDataFrame(chunk.astype("string"))
            .withColumn("_source_file", F.lit(path.name))
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
        )
        # mergeSchema: DOL adds columns between years (FY2024 had 96, FY2025 has 98)
        sdf.write.format("delta").mode("append").option("mergeSchema", "true").save(table)
        total += len(chunk)

    control.log_file(spark, cfg, source.name, path.name, path.stat().st_size, total, batch_id)
    return total


def run(spark: SparkSession, cfg: Config) -> dict[str, int]:
    """Load every file that isn't in the file log yet. Returns {file_name: rows}."""
    loaded = {}
    for source in cfg.sources:
        already = control.loaded_files(spark, cfg, source.name)
        files = sorted(cfg.landing_dir(source).glob(source.file_pattern))
        new_files = [f for f in files if f.name not in already]
        if not new_files:
            log.info("bronze %s: nothing new (%d files already loaded)", source.name, len(already))
            continue
        for path in new_files:
            rows = ingest_file(spark, cfg, source, path)
            log.info("bronze %s: %s -> %d rows", source.name, path.name, rows)
            loaded[path.name] = rows
    return loaded
