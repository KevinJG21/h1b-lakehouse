"""Gold: a star schema built for reporting.

    fact_lca          one row per case
    dim_employer      SCD type 2 - keeps every version of an employer's details
    dim_occupation    SOC code -> title (type 1, rebuilt each run)
    dim_state         state -> region, used for row-level security
    dim_date          calendar + federal fiscal year

Only silver rows that changed since the last gold run are processed.
"""
import logging
from datetime import date, datetime, timedelta

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse import control
from lakehouse.config import Config

log = logging.getLogger(__name__)

STEP = "gold"


# ---------- dim_employer (SCD2) ----------

def employer_snapshot(changed: DataFrame, tracked: list[str], untracked: list[str] = ()) -> DataFrame:
    """One row per employer: its details as of its most recent filing in this batch.

    Only `tracked` columns go into attr_hash, so only they can open a new version.
    `untracked` columns are carried along with whatever value the version started with.

    effective_from = the first filing in the batch that already shows those details,
    so if an employer moved offices in July, the new version starts in July.
    """
    attrs = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in tracked]
    rows = changed.withColumn("attr_hash", F.sha2(F.concat_ws("|", *attrs), 256))

    w = Window.partitionBy("employer_key").orderBy(F.col("decision_date").desc(), F.col("case_number").desc())
    latest = (
        rows.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
        .select("employer_key", "employer_name", *tracked, *untracked, "attr_hash")
    )
    first_seen = rows.groupBy("employer_key").agg(F.min("decision_date").alias("first_seen"))
    effective = rows.join(latest.select("employer_key", "attr_hash"), ["employer_key", "attr_hash"]) \
        .groupBy("employer_key").agg(F.min("decision_date").alias("effective_from"))
    return latest.join(first_seen, "employer_key").join(effective, "employer_key")


def merge_employer_scd2(spark: SparkSession, snapshot: DataFrame, path: str, columns: list[str]) -> dict:
    new_rows = (
        snapshot
        .withColumn("valid_from", F.col("first_seen"))
        .withColumn("valid_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
    )
    new_rows = new_rows.withColumn("employer_sk", F.abs(F.xxhash64("employer_key", "valid_from"))) \
        .drop("first_seen", "effective_from")

    if not DeltaTable.isDeltaTable(spark, path):
        new_rows.write.format("delta").save(path)
        return {"new_employers": new_rows.count(), "new_versions": 0}

    dim = DeltaTable.forPath(spark, path)
    current = dim.toDF().where("is_current").select("employer_key", F.col("attr_hash").alias("current_hash"))

    # employers we already know whose tracked details changed
    changed = (
        snapshot.join(current, "employer_key")
        .where(F.col("attr_hash") != F.col("current_hash"))
        .drop("current_hash")
    )

    # the classic delta SCD2 trick: each changed employer goes in twice.
    #  - merge_key = employer_key -> matches the current row and closes it
    #  - merge_key = null         -> never matches, so it's inserted as the new current row
    # brand new employers only go in once (merge_key = employer_key, no match -> insert)
    staged = (
        changed.withColumn("merge_key", F.lit(None).cast("string"))
        .unionByName(snapshot.withColumn("merge_key", F.col("employer_key")))
    )

    insert_values = {c: f"s.{c}" for c in ["employer_key", "employer_name", *columns, "attr_hash"]}
    insert_values.update({
        # a new version starts at the filing that showed the change; a new employer at its first filing
        "valid_from": "CASE WHEN s.merge_key IS NULL THEN s.effective_from ELSE s.first_seen END",
        "valid_to": "CAST(NULL AS DATE)",
        "is_current": "true",
        "employer_sk": "abs(xxhash64(s.employer_key, "
                       "CASE WHEN s.merge_key IS NULL THEN s.effective_from ELSE s.first_seen END))",
    })

    (
        dim.alias("t")
        .merge(staged.alias("s"), "t.employer_key = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(
            condition="t.attr_hash <> s.attr_hash",
            set={"is_current": "false", "valid_to": "s.effective_from"},
        )
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )
    m = dim.history(1).select("operationMetrics").first()[0]
    closed = int(m["numTargetRowsUpdated"])
    return {"new_employers": int(m["numTargetRowsInserted"]) - closed, "new_versions": closed}


# ---------- small dimensions ----------

def build_dim_occupation(silver: DataFrame) -> DataFrame:
    # the same SOC code is occasionally filed with slightly different titles; take the most common one
    counts = silver.where(F.col("soc_code").isNotNull()).groupBy("soc_code", "soc_title").count()
    w = Window.partitionBy("soc_code").orderBy(F.col("count").desc(), F.col("soc_title"))
    return (
        counts.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
        .select("soc_code", "soc_title", F.substring("soc_code", 1, 2).alias("soc_major_group"))
    )


def build_dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    days = (end - start).days + 1
    rows = [(start + timedelta(days=i),) for i in range(days)]
    d = F.col("date")
    return (
        spark.createDataFrame(rows, "date date")
        .select(
            F.date_format(d, "yyyyMMdd").cast("int").alias("date_key"),
            d,
            F.year(d).alias("year"),
            F.month(d).alias("month"),
            F.date_format(d, "MMM").alias("month_name"),
            F.quarter(d).alias("quarter"),
            F.when(F.month(d) >= 10, F.year(d) + 1).otherwise(F.year(d)).alias("fiscal_year"),
            # federal FY starts in October, so Oct-Dec is fiscal Q1
            (F.floor(((F.month(d) + 2) % 12) / 3) + 1).cast("int").alias("fiscal_quarter"),
            F.date_format(d, "E").alias("day_name"),
        )
    )


def date_key(col):
    return F.date_format(col, "yyyyMMdd").cast("int")


# ---------- fact ----------

def build_fact(changed: DataFrame, dim_employer: DataFrame) -> DataFrame:
    dim = dim_employer.select("employer_sk", "employer_key", "valid_from", "valid_to", "is_current")

    # point-in-time lookup: the employer version that was valid on the decision date
    in_window = (
        (F.col("c.decision_date") >= F.col("d.valid_from"))
        & (F.col("d.valid_to").isNull() | (F.col("c.decision_date") < F.col("d.valid_to")))
    )
    pit = changed.alias("c").join(
        dim.alias("d"), (F.col("c.employer_key") == F.col("d.employer_key")) & in_window, "left"
    ).select("c.*", F.col("d.employer_sk").alias("pit_sk"))

    # anything older than the first version we know of falls back to the current version
    current = dim.where("is_current").select("employer_key", F.col("employer_sk").alias("current_sk"))
    with_sk = pit.join(current, "employer_key", "left") \
        .withColumn("employer_sk", F.coalesce("pit_sk", "current_sk"))

    return with_sk.select(
        "case_number",
        "employer_sk",
        "soc_code",
        "worksite_state",
        date_key(F.col("received_date")).alias("received_date_key"),
        date_key(F.col("decision_date")).alias("decision_date_key"),
        "fiscal_year",
        "case_status",
        F.col("case_status").startswith("Certified").alias("is_certified"),
        (F.col("case_status") == "Denied").alias("is_denied"),
        "visa_class",
        "pw_wage_level",
        "full_time",
        "worker_positions",
        "wage_from_annual",
        "prevailing_wage_annual",
        F.round(
            (F.col("wage_from_annual") - F.col("prevailing_wage_annual")) / F.col("prevailing_wage_annual"), 4
        ).alias("wage_premium_pct"),
        F.datediff("decision_date", "received_date").alias("processing_days"),
        "has_agent",
        "law_firm_name",
    )


def merge_fact(spark: SparkSession, fact: DataFrame, path: str, run_ts: datetime) -> dict:
    fact = fact.withColumn("_updated_at", F.lit(run_ts).cast("timestamp"))
    if not DeltaTable.isDeltaTable(spark, path):
        fact.write.format("delta").save(path)
        return {"inserted": spark.read.format("delta").load(path).count(), "updated": 0}
    t = DeltaTable.forPath(spark, path)
    t.alias("t").merge(fact.alias("s"), "t.case_number = s.case_number") \
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    m = t.history(1).select("operationMetrics").first()[0]
    return {"inserted": int(m["numTargetRowsInserted"]), "updated": int(m["numTargetRowsUpdated"])}


def run(spark: SparkSession, cfg: Config) -> dict:
    silver_path = cfg.table("silver", "lca_case")
    if not DeltaTable.isDeltaTable(spark, silver_path):
        log.info("gold: silver is empty, nothing to do")
        return {}

    watermark = control.get_watermark(spark, cfg, STEP)
    changed = control.read_since(spark, silver_path, "_updated_at", watermark).cache()
    new_watermark = changed.agg(F.max("_updated_at")).first()[0]
    if new_watermark is None:
        log.info("gold: no silver changes since %s", watermark)
        changed.unpersist()
        return {}

    run_ts = datetime.now()
    tracked, untracked = cfg.employer_tracked_columns, cfg.employer_untracked_columns
    result = {"changed_cases": changed.count()}

    emp_path = cfg.table("gold", "dim_employer")
    snapshot = employer_snapshot(changed, tracked, untracked)
    result["dim_employer"] = merge_employer_scd2(spark, snapshot, emp_path, tracked + untracked)

    fact = build_fact(changed, spark.read.format("delta").load(emp_path))
    result["fact_lca"] = merge_fact(spark, fact, cfg.table("gold", "fact_lca"), run_ts)
    changed.unpersist()

    # small dims are cheap enough to rebuild from scratch each run
    silver = spark.read.format("delta").load(silver_path)
    build_dim_occupation(silver).write.format("delta").mode("overwrite").save(cfg.table("gold", "dim_occupation"))

    # cover whole fiscal years, from the earliest received date to the latest decision
    lo, hi = silver.agg(F.min("received_date"), F.max("decision_date")).first()
    lo = lo or hi
    start = date(lo.year if lo.month >= 10 else lo.year - 1, 10, 1)
    end = date(hi.year + 1 if hi.month >= 10 else hi.year, 9, 30)
    build_dim_date(spark, start, end).write.format("delta").mode("overwrite").save(cfg.table("gold", "dim_date"))

    spark.read.format("delta").load(cfg.table("silver", "ref_state")) \
        .write.format("delta").mode("overwrite").save(cfg.table("gold", "dim_state"))

    control.set_watermark(spark, cfg, STEP, new_watermark)
    log.info("gold: %s", result)
    return result
