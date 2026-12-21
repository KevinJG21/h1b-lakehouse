from datetime import date

from conftest import bronze_row
from pyspark.sql import functions as F

from lakehouse import gold, silver


def silver_rows(spark, cfg, make_bronze, *rows):
    return silver.clean_lca(make_bronze(*rows), cfg)


def load_employers(spark, cfg, df):
    tracked, untracked = cfg.employer_tracked_columns, cfg.employer_untracked_columns
    snap = gold.employer_snapshot(df, tracked, untracked)
    return gold.merge_employer_scd2(spark, snap, cfg.table("gold", "dim_employer"), tracked + untracked)


def employer_versions(spark, cfg):
    return (spark.read.format("delta").load(cfg.table("gold", "dim_employer"))
            .orderBy("valid_from").collect())


def test_scd2_new_version_when_employer_moves(spark, cfg, make_bronze):
    q1 = silver_rows(spark, cfg, make_bronze, bronze_row(decision_date="2025-11-10"))
    assert load_employers(spark, cfg, q1) == {"new_employers": 1, "new_versions": 0}

    # same employer files again from a new office in Holmdel
    q2 = silver_rows(spark, cfg, make_bronze,
                     bronze_row(case_number="B-1", decision_date="2026-02-02",
                                employer_city="Holmdel", employer_postal_code="07733"),
                     bronze_row(case_number="B-2", decision_date="2026-03-15",
                                employer_city="Holmdel", employer_postal_code="07733"))
    assert load_employers(spark, cfg, q2) == {"new_employers": 0, "new_versions": 1}

    old, new = employer_versions(spark, cfg)
    assert (old.employer_city, old.is_current, old.valid_to) == ("MATAWAN", False, date(2026, 2, 2))
    # the new version starts at the FIRST filing from the new office, not the latest one
    assert (new.employer_city, new.is_current, new.valid_from, new.valid_to) == (
        "HOLMDEL", True, date(2026, 2, 2), None)


def test_scd2_no_change_means_no_new_rows(spark, cfg, make_bronze):
    df = silver_rows(spark, cfg, make_bronze, bronze_row())
    load_employers(spark, cfg, df)
    again = silver_rows(spark, cfg, make_bronze, bronze_row(case_number="B-1", decision_date="2026-01-05"))
    assert load_employers(spark, cfg, again) == {"new_employers": 0, "new_versions": 0}
    assert len(employer_versions(spark, cfg)) == 1


def test_untracked_column_change_does_not_create_a_version(spark, cfg, make_bronze):
    load_employers(spark, cfg, silver_rows(spark, cfg, make_bronze, bronze_row(naics_code="51319")))
    later = silver_rows(spark, cfg, make_bronze,
                        bronze_row(case_number="B-1", decision_date="2026-02-02", naics_code="513120"))
    assert load_employers(spark, cfg, later) == {"new_employers": 0, "new_versions": 0}
    assert employer_versions(spark, cfg)[0].naics_code == "51319"


def test_fact_points_at_the_version_valid_on_the_decision_date(spark, cfg, make_bronze):
    q1 = silver_rows(spark, cfg, make_bronze, bronze_row(case_number="OLD", decision_date="2025-11-10"))
    load_employers(spark, cfg, q1)
    q2 = silver_rows(spark, cfg, make_bronze,
                     bronze_row(case_number="NEW", decision_date="2026-02-02", employer_city="Holmdel"))
    load_employers(spark, cfg, q2)

    dim = spark.read.format("delta").load(cfg.table("gold", "dim_employer"))
    fact = gold.build_fact(q1.unionByName(q2), dim)
    cities = {r.case_number: r.employer_city
              for r in fact.join(dim, "employer_sk").select("case_number", "employer_city").collect()}
    assert cities == {"OLD": "MATAWAN", "NEW": "HOLMDEL"}


def test_fact_measures(spark, cfg, make_bronze):
    df = silver_rows(spark, cfg, make_bronze, bronze_row())
    load_employers(spark, cfg, df)
    dim = spark.read.format("delta").load(cfg.table("gold", "dim_employer"))
    row = gold.build_fact(df, dim).first()
    assert row.is_certified and not row.is_denied
    assert row.processing_days == 7
    assert row.decision_date_key == 20251110
    assert row.wage_premium_pct == round((104000 - 90000) / 90000, 4)


def test_dim_date_fiscal_quarters(spark):
    d = gold.build_dim_date(spark, date(2025, 10, 1), date(2026, 9, 30))
    assert d.count() == 365
    by_month = {r.month: r.fiscal_quarter for r in d.select("month", "fiscal_quarter").distinct().collect()}
    assert by_month[10] == 1 and by_month[1] == 2 and by_month[4] == 3 and by_month[9] == 4
    assert d.where(F.col("date") == "2025-10-01").first().fiscal_year == 2026
