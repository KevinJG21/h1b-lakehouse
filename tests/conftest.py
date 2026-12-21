import pytest

from lakehouse.config import Config
from lakehouse.spark import get_spark


@pytest.fixture(scope="session")
def spark():
    # no JDBC driver needed for unit tests, which keeps startup fast and offline-friendly
    s = get_spark("h1b-lakehouse-tests", with_jdbc=False)
    yield s
    s.stop()


@pytest.fixture
def cfg(tmp_path):
    """Real config, but every delta table goes to a throwaway folder."""
    return Config(lake_path=str(tmp_path / "lake"))


# a minimal bronze row: only the columns silver reads, all as text like bronze stores them
BRONZE_COLUMNS = [
    "case_number", "case_status", "received_date", "decision_date", "visa_class", "job_title",
    "soc_code", "soc_title", "full_time_position", "employer_name", "employer_city", "employer_state",
    "employer_postal_code", "naics_code", "worksite_state", "wage_rate_of_pay_from", "wage_unit_of_pay",
    "prevailing_wage", "pw_unit_of_pay", "pw_wage_level", "h_1b_dependent", "willful_violator",
    "lawfirm_name_business_name",
]


def bronze_row(**overrides):
    row = {
        "case_number": "I-200-25001-000001",
        "case_status": "Certified",
        "received_date": "2025-11-03",
        "decision_date": "2025-11-10",
        "visa_class": "H-1B",
        "job_title": "data engineer",
        "soc_code": "15-1252.00",
        "soc_title": "Software Developers",
        "full_time_position": "Y",
        "employer_name": "Acme Analytics, Inc.",
        "employer_city": "Matawan",
        "employer_state": "NJ",
        "employer_postal_code": "7747",
        "naics_code": "541512",
        "worksite_state": "NJ",
        "wage_rate_of_pay_from": "50.00",
        "wage_unit_of_pay": "Hour",
        "prevailing_wage": "90000",
        "pw_unit_of_pay": "Year",
        "pw_wage_level": "II",
        "h_1b_dependent": "No",
        "willful_violator": "No",
        "lawfirm_name_business_name": "Fragomen, Del Rey, Bernsen & Loewy, LLP",
    }
    row.update(overrides)
    return row


@pytest.fixture
def make_bronze(spark):
    from datetime import datetime

    from pyspark.sql import functions as F

    def _make(*rows, ingested_at=datetime(2026, 1, 1)):
        df = spark.createDataFrame([[r[c] for c in BRONZE_COLUMNS] for r in rows],
                                   ", ".join(f"{c} string" for c in BRONZE_COLUMNS))
        return (df.withColumn("_source_file", F.lit("test.xlsx"))
                  .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp")))
    return _make
