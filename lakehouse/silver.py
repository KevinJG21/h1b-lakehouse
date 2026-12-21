"""Silver: one clean, typed row per LCA case.

Reads only the bronze rows that arrived since the last run (watermark on
_ingested_at), cleans them, and upserts into silver.lca_case on case_number.
A case can show up again in a later file (certified in one quarter, withdrawn
in the next), so it's an upsert, not an append. The row hash makes sure a
re-delivered, unchanged row doesn't get rewritten or sent downstream.
"""
import logging
from datetime import datetime

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse import control
from lakehouse import transforms as T
from lakehouse.config import Config

log = logging.getLogger(__name__)

CASE_STATUSES = ["Certified", "Certified - Withdrawn", "Denied", "Withdrawn"]

# columns that make up "the case" - if none of these changed, the row is left alone
HASH_COLUMNS = [
    "case_status", "decision_date", "original_cert_date", "visa_class", "job_title", "soc_code",
    "employer_name", "employer_city", "employer_state", "employer_postal_code", "naics_code",
    "worksite_city", "worksite_state", "wage_from_annual", "prevailing_wage_annual",
    "pw_wage_level", "h1b_dependent", "willful_violator", "law_firm_name",
]


def _col(df: DataFrame, name: str):
    # older files may not have every column; treat a missing one as all nulls
    return F.col(name) if name in df.columns else F.lit(None).cast("string")


def clean_lca(df: DataFrame, cfg: Config) -> DataFrame:
    c = lambda name: _col(df, name)  # noqa: E731
    units = cfg.wage_unit_to_annual

    status = T.clean_text(c("case_status"))
    # the files spell it both "Certified-Withdrawn" and "Certified - Withdrawn"
    status = F.regexp_replace(status, r"\s*-\s*", " - ")

    out = df.select(
        T.clean_text(c("case_number")).alias("case_number"),
        status.alias("case_status"),
        T.to_date(c("received_date")).alias("received_date"),
        T.to_date(c("decision_date")).alias("decision_date"),
        T.to_date(c("original_cert_date")).alias("original_cert_date"),
        T.clean_text(c("visa_class")).alias("visa_class"),
        F.upper(T.clean_text(c("job_title"))).alias("job_title"),
        T.soc_code(c("soc_code")).alias("soc_code"),
        T.clean_text(c("soc_title")).alias("soc_title"),
        T.yes_no(c("full_time_position")).alias("full_time"),
        T.to_date(c("begin_date")).alias("begin_date"),
        T.to_date(c("end_date")).alias("end_date"),
        T.to_int(c("total_worker_positions")).alias("worker_positions"),
        T.clean_text(c("employer_name")).alias("employer_name"),
        T.clean_company_name(c("employer_name")).alias("employer_key"),
        F.upper(T.clean_text(c("employer_city"))).alias("employer_city"),
        F.upper(T.clean_text(c("employer_state"))).alias("employer_state"),
        T.zip5(c("employer_postal_code")).alias("employer_postal_code"),
        T.clean_text(c("naics_code")).alias("naics_code"),
        T.yes_no(c("agent_representing_employer")).alias("has_agent"),
        T.apply_aliases(T.clean_company_name(c("lawfirm_name_business_name")), cfg.law_firm_aliases)
        .alias("law_firm_name"),
        F.upper(T.clean_text(c("worksite_city"))).alias("worksite_city"),
        F.upper(T.clean_text(c("worksite_state"))).alias("worksite_state"),
        T.zip5(c("worksite_postal_code")).alias("worksite_postal_code"),
        T.to_amount(c("wage_rate_of_pay_from")).alias("wage_from"),
        T.to_amount(c("wage_rate_of_pay_to")).alias("wage_to"),
        T.clean_text(c("wage_unit_of_pay")).alias("wage_unit"),
        T.to_amount(c("prevailing_wage")).alias("prevailing_wage"),
        T.clean_text(c("pw_unit_of_pay")).alias("pw_unit"),
        T.clean_text(c("pw_wage_level")).alias("pw_wage_level"),
        T.yes_no(c("h_1b_dependent")).alias("h1b_dependent"),
        T.yes_no(c("willful_violator")).alias("willful_violator"),
        F.col("_source_file"),
        F.col("_ingested_at"),
    )

    return (
        out
        .withColumn("wage_from_annual", T.annualize(F.col("wage_from"), F.col("wage_unit"), units))
        .withColumn("prevailing_wage_annual", T.annualize(F.col("prevailing_wage"), F.col("pw_unit"), units))
        .withColumn("fiscal_year", T.fiscal_year(F.col("decision_date")))
    )


def split_rejects(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Rows we can't use go to a rejects table with a reason instead of being silently dropped."""
    reason = (
        F.when(F.col("case_number").isNull(), "missing case_number")
        .when(~F.col("case_status").isin(CASE_STATUSES) | F.col("case_status").isNull(), "unknown case_status")
        .when(F.col("decision_date").isNull(), "missing decision_date")
        .when(F.col("employer_key").isNull(), "missing employer_name")
    )
    tagged = df.withColumn("reject_reason", reason)
    good = tagged.where(F.col("reject_reason").isNull()).drop("reject_reason")
    bad = tagged.where(F.col("reject_reason").isNotNull())
    return good, bad


def latest_per_case(df: DataFrame) -> DataFrame:
    """A case can show up in several files in one run; keep its newest version."""
    w = Window.partitionBy("case_number").orderBy(
        F.col("decision_date").desc_nulls_last(), F.col("_ingested_at").desc()
    )
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def add_row_hash(df: DataFrame) -> DataFrame:
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in HASH_COLUMNS]
    return df.withColumn("row_hash", F.sha2(F.concat_ws("|", *parts), 256))


def merge_into(spark: SparkSession, df: DataFrame, path: str, run_ts: datetime) -> dict:
    df = df.withColumn("_updated_at", F.lit(run_ts).cast("timestamp"))
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").save(path)
        n = spark.read.format("delta").load(path).count()
        return {"inserted": n, "updated": 0}

    target = DeltaTable.forPath(spark, path)
    (
        target.alias("t")
        .merge(df.alias("s"), "t.case_number = s.case_number")
        # only touch the row if something changed, and never let an older file overwrite a newer decision
        .whenMatchedUpdateAll(condition="t.row_hash <> s.row_hash AND s.decision_date >= t.decision_date")
        .whenNotMatchedInsertAll()
        .execute()
    )
    metrics = target.history(1).select("operationMetrics").first()[0]
    return {"inserted": int(metrics["numTargetRowsInserted"]), "updated": int(metrics["numTargetRowsUpdated"])}


def run_lca(spark: SparkSession, cfg: Config) -> dict:
    source = cfg.source("lca_disclosure")
    step = "silver.lca_case"
    bronze_path = cfg.table("bronze", source.bronze_table)
    if not DeltaTable.isDeltaTable(spark, bronze_path):
        log.info("silver lca_case: bronze table is empty, nothing to do")
        return {}

    watermark = control.get_watermark(spark, cfg, step)
    incoming = control.read_since(spark, bronze_path, "_ingested_at", watermark)
    new_watermark = incoming.agg(F.max("_ingested_at")).first()[0]
    if new_watermark is None:
        log.info("silver lca_case: no new bronze rows since %s", watermark)
        return {}

    run_ts = datetime.now()
    cleaned = clean_lca(incoming, cfg)
    good, bad = split_rejects(cleaned)

    bad.withColumn("_rejected_at", F.lit(run_ts).cast("timestamp")).write.format("delta").mode("append") \
        .option("mergeSchema", "true").save(cfg.table("silver", "lca_case_rejects"))

    good = add_row_hash(latest_per_case(good))
    result = merge_into(spark, good, cfg.table("silver", "lca_case"), run_ts)
    result["rejected"] = spark.read.format("delta").load(cfg.table("silver", "lca_case_rejects")) \
        .where(F.col("_rejected_at") == F.lit(run_ts)).count()

    control.set_watermark(spark, cfg, step, new_watermark)
    log.info("silver lca_case: %s (watermark %s -> %s)", result, watermark, new_watermark)
    return result


def run_states(spark: SparkSession, cfg: Config) -> None:
    """Tiny reference table: full refresh every run is simpler than tracking changes."""
    source = cfg.source("ref_state")
    bronze_path = cfg.table("bronze", source.bronze_table)
    if not DeltaTable.isDeltaTable(spark, bronze_path):
        return
    bronze = spark.read.format("delta").load(bronze_path)
    latest = bronze.agg(F.max("_ingested_at")).first()[0]
    (
        bronze.where(F.col("_ingested_at") == latest)
        .select(
            F.upper(T.clean_text(F.col("state_code"))).alias("state_code"),
            T.clean_text(F.col("state_name")).alias("state_name"),
            T.clean_text(F.col("region")).alias("region"),
            T.clean_text(F.col("division")).alias("division"),
        )
        .write.format("delta").mode("overwrite").save(cfg.table("silver", "ref_state"))
    )


def run(spark: SparkSession, cfg: Config) -> dict:
    run_states(spark, cfg)
    return run_lca(spark, cfg)
