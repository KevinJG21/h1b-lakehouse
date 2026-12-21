from datetime import datetime

from conftest import bronze_row

from lakehouse import silver


def clean(spark, cfg, make_bronze, *rows):
    return silver.clean_lca(make_bronze(*rows), cfg)


def test_clean_lca_types_and_derived_columns(spark, cfg, make_bronze):
    row = clean(spark, cfg, make_bronze, bronze_row()).first()
    assert row.employer_key == "ACME ANALYTICS"
    assert row.employer_postal_code == "07747"
    assert row.wage_from_annual == 104000.0          # $50/hour * 2080
    assert row.prevailing_wage_annual == 90000.0
    assert row.fiscal_year == 2026                   # Nov 2025 is FY2026
    assert row.h1b_dependent is False
    assert row.soc_code == "15-1252"


def test_status_spellings_are_normalized(spark, cfg, make_bronze):
    df = clean(spark, cfg, make_bronze, bronze_row(case_status="Certified-Withdrawn"))
    assert df.first().case_status == "Certified - Withdrawn"


def test_rejects_get_a_reason(spark, cfg, make_bronze):
    df = clean(spark, cfg, make_bronze,
               bronze_row(),
               bronze_row(case_number=None),
               bronze_row(case_number="X-2", case_status="Pending"),
               bronze_row(case_number="X-3", decision_date="soon"))
    good, bad = silver.split_rejects(df)
    assert good.count() == 1
    assert sorted(r.reject_reason for r in bad.collect()) == [
        "missing case_number", "missing decision_date", "unknown case_status"]


def test_latest_version_of_a_case_wins(spark, cfg, make_bronze):
    df = clean(spark, cfg, make_bronze,
               bronze_row(case_status="Certified", decision_date="2025-11-10"),
               bronze_row(case_status="Certified-Withdrawn", decision_date="2026-02-01"))
    rows = silver.latest_per_case(df).collect()
    assert len(rows) == 1
    assert rows[0].case_status == "Certified - Withdrawn"


def test_merge_is_idempotent_and_picks_up_real_changes(spark, cfg, make_bronze):
    path = cfg.table("silver", "lca_case")

    def load(*rows, ts):
        df = silver.add_row_hash(silver.latest_per_case(clean(spark, cfg, make_bronze, *rows)))
        return silver.merge_into(spark, df, path, ts)

    first = load(bronze_row(), bronze_row(case_number="B-1"), ts=datetime(2026, 1, 1))
    assert first == {"inserted": 2, "updated": 0}

    # the same two cases arrive again unchanged (a re-run, or a re-delivered file): nothing should be rewritten
    again = load(bronze_row(), bronze_row(case_number="B-1"), ts=datetime(2026, 4, 1))
    assert again == {"inserted": 0, "updated": 0}

    # one case gets withdrawn, one new case arrives
    later = load(bronze_row(case_status="Certified-Withdrawn", decision_date="2026-05-01"),
                 bronze_row(case_number="B-1"), bronze_row(case_number="C-1"), ts=datetime(2026, 7, 1))
    assert later == {"inserted": 1, "updated": 1}


def test_older_file_cannot_overwrite_newer_decision(spark, cfg, make_bronze):
    path = cfg.table("silver", "lca_case")
    newer = silver.add_row_hash(clean(spark, cfg, make_bronze,
                                      bronze_row(case_status="Withdrawn", decision_date="2026-03-01")))
    silver.merge_into(spark, newer, path, datetime(2026, 1, 1))

    older = silver.add_row_hash(clean(spark, cfg, make_bronze, bronze_row(decision_date="2025-11-10")))
    assert silver.merge_into(spark, older, path, datetime(2026, 2, 1))["updated"] == 0
