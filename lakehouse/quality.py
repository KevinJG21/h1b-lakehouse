"""Data quality checks that run after gold and before anything reaches SQL Server.

Each check counts the rows that break a rule. 'error' checks stop the pipeline,
so a bad load never makes it into the warehouse; 'warn' checks are logged and
kept in _control/dq_results so you can see trends over time.
"""
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Callable

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import Config

log = logging.getLogger(__name__)


class DataQualityError(Exception):
    pass


@dataclass
class Check:
    name: str
    table: str
    severity: str  # "error" or "warn"
    failing_rows: Callable[[dict[str, DataFrame]], int]


def duplicates(df: DataFrame, key: str) -> int:
    return df.groupBy(key).count().where("count > 1").count()


CHECKS = [
    Check("case_number is unique", "silver.lca_case", "error",
          lambda t: duplicates(t["silver.lca_case"], "case_number")),
    Check("decision_date on or after received_date", "silver.lca_case", "warn",
          lambda t: t["silver.lca_case"].where("decision_date < received_date").count()),
    Check("annual wage between $10k and $2M", "silver.lca_case", "warn",
          lambda t: t["silver.lca_case"]
          .where("wage_from_annual IS NOT NULL AND (wage_from_annual < 10000 OR wage_from_annual > 2000000)")
          .count()),
    Check("every fact row has an employer", "gold.fact_lca", "error",
          lambda t: t["gold.fact_lca"].where("employer_sk IS NULL").count()),
    Check("case_number is unique", "gold.fact_lca", "error",
          lambda t: duplicates(t["gold.fact_lca"], "case_number")),
    Check("fact row count matches silver", "gold.fact_lca", "error",
          lambda t: abs(t["gold.fact_lca"].count() - t["silver.lca_case"].count())),
    Check("one current row per employer", "gold.dim_employer", "error",
          lambda t: duplicates(t["gold.dim_employer"].where("is_current"), "employer_key")),
    Check("valid_to after valid_from", "gold.dim_employer", "error",
          lambda t: t["gold.dim_employer"].where("valid_to IS NOT NULL AND valid_to < valid_from").count()),
    Check("worksite state is a known state", "gold.fact_lca", "warn",
          lambda t: t["gold.fact_lca"].join(t["gold.dim_state"],
                                            F.col("worksite_state") == F.col("state_code"), "left_anti").count()),
]


def run(spark: SparkSession, cfg: Config) -> list[dict]:
    names = ["silver.lca_case", "gold.fact_lca", "gold.dim_employer", "gold.dim_state"]
    tables = {}
    for name in names:
        layer, table = name.split(".")
        path = cfg.table(layer, table)
        if not DeltaTable.isDeltaTable(spark, path):
            log.info("quality: %s doesn't exist yet, skipping checks", name)
            return []
        tables[name] = spark.read.format("delta").load(path)

    run_ts = datetime.now()
    results = []
    for check in CHECKS:
        failed = check.failing_rows(tables)
        passed = failed == 0
        results.append({"run_at": run_ts, "table_name": check.table, "check_name": check.name,
                        "severity": check.severity, "failing_rows": failed, "passed": passed})
        level = logging.INFO if passed else (logging.ERROR if check.severity == "error" else logging.WARNING)
        log.log(level, "quality %-4s %-18s %-40s failing=%d", "ok" if passed else "FAIL",
                check.table, check.name, failed)

    spark.createDataFrame(results).write.format("delta").mode("append") \
        .save(cfg.table("_control", "dq_results"))

    errors = [r for r in results if not r["passed"] and r["severity"] == "error"]
    if errors:
        raise DataQualityError(f"{len(errors)} error-level check(s) failed: "
                               + "; ".join(f"{r['table_name']}: {r['check_name']}" for r in errors))
    return results
