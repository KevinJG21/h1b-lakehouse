from datetime import date

import pytest
from pyspark.sql import functions as F

from lakehouse import transforms as T
from lakehouse.bronze import cell_to_text, normalize_column


def apply(spark, fn, values):
    df = spark.createDataFrame([(v,) for v in values], "v string")
    return [r[0] for r in df.select(fn(F.col("v"))).collect()]


def test_company_name_variants_collapse_to_one_key(spark):
    names = ["Infosys Limited", "INFOSYS LTD.", "infosys  ltd", "Infosys, Ltd"]
    assert set(apply(spark, T.clean_company_name, names)) == {"INFOSYS"}


def test_company_name_keeps_words_that_only_look_like_suffixes(spark):
    assert apply(spark, T.clean_company_name, ["Costco Wholesale Corp"]) == ["COSTCO WHOLESALE"]
    assert apply(spark, T.clean_company_name, ["Johnson & Johnson"]) == ["JOHNSON AND JOHNSON"]


def test_law_firm_spellings(spark):
    aliases = {"^FRAGOMEN": "FRAGOMEN DEL REY BERNSEN AND LOEWY"}
    raw = ["Fragomen, Del Rey, Bernsen & Loewy,LLP", "Fragomen - San Diego", "Berry Appleman & Leiden LLP"]
    cleaned = apply(spark, lambda c: T.apply_aliases(T.clean_company_name(c), aliases), raw)
    assert cleaned == ["FRAGOMEN DEL REY BERNSEN AND LOEWY", "FRAGOMEN DEL REY BERNSEN AND LOEWY",
                       "BERRY APPLEMAN AND LEIDEN"]


def test_annualize_wages(spark):
    units = {"Hour": 2080, "Week": 52, "Bi-Weekly": 26, "Month": 12, "Year": 1}
    df = spark.createDataFrame(
        [(50.0, "Hour"), (2000.0, "Week"), (10000.0, "Month"), (120000.0, "Year"), (1.0, "Fortnight")],
        "amount double, unit string",
    )
    result = [r[0] for r in df.select(T.annualize(F.col("amount"), F.col("unit"), units)).collect()]
    assert result == [104000.0, 104000.0, 120000.0, 120000.0, None]


@pytest.mark.parametrize("raw, expected", [
    ("7747", "07747"),
    ("07747-1234", "07747"),
    ("94043", "94043"),
    (None, None),
    ("N/A", None),
])
def test_zip5(spark, raw, expected):
    assert apply(spark, T.zip5, [raw]) == [expected]


def test_amounts_and_bad_values(spark):
    assert apply(spark, T.to_amount, ["$85,000.00", "92000", "see attached", None]) == [85000.0, 92000.0, None, None]


def test_dates_in_both_formats(spark):
    assert apply(spark, T.to_date, ["2025-10-01", "10/1/2025", "not a date"]) == [
        date(2025, 10, 1), date(2025, 10, 1), None]


def test_soc_code(spark):
    assert apply(spark, T.soc_code, ["15-1252.00", "15-1252", "Software"]) == ["15-1252", "15-1252", None]


def test_federal_fiscal_year(spark):
    df = spark.createDataFrame([(date(2025, 9, 30),), (date(2025, 10, 1),)], "d date")
    assert [r[0] for r in df.select(T.fiscal_year(F.col("d"))).collect()] == [2025, 2026]


def test_bronze_column_names():
    assert normalize_column("H-1B_DEPENDENT") == "h_1b_dependent"
    assert normalize_column(" Case Number ") == "case_number"


def test_bronze_cell_to_text():
    from datetime import datetime
    assert cell_to_text(7747.0) == "7747"
    assert cell_to_text(52.5) == "52.5"
    assert cell_to_text(datetime(2025, 10, 1, 0, 0)) == "2025-10-01"
    assert cell_to_text("  ") is None
