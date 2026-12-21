"""Small column-level cleaning functions used by silver and gold.

Kept separate so they can be unit tested without running the whole pipeline.
Spark 4 runs in ANSI mode, where a bad cast throws instead of returning null,
so everything here uses the try_* versions.
"""
from pyspark.sql import Column
from pyspark.sql import functions as F

COMPANY_SUFFIXES = r"\b(INC|INCORPORATED|LLC|L L C|CORP|CORPORATION|CO|COMPANY|LTD|LIMITED|LP|LLP|PC|PLLC|PLC)$"


def clean_text(col: Column) -> Column:
    """Trim and collapse runs of whitespace. Empty strings become null."""
    c = F.trim(F.regexp_replace(col, r"\s+", " "))
    return F.when(c == "", None).otherwise(c)


def clean_company_name(col: Column) -> Column:
    """'Infosys Limited' and 'INFOSYS LTD.' both -> 'INFOSYS'.

    Used as the employer's business key. Not perfect (no fuzzy matching),
    but it merges the obvious spelling variants.
    """
    c = F.upper(col)
    c = F.regexp_replace(c, "&", " AND ")
    # commas become spaces ("LOEWY,LLP" -> "LOEWY LLP"), dots and quotes just go ("L.L.C." -> "LLC")
    c = F.regexp_replace(c, r"[,()/]", " ")
    c = F.regexp_replace(c, r"[.'\"]", "")
    c = F.regexp_replace(c, r"\s+", " ")
    c = F.trim(c)
    # strip up to two trailing suffixes ("FOO CO LTD")
    for _ in range(2):
        c = F.trim(F.regexp_replace(c, COMPANY_SUFFIXES, ""))
    return F.when(c == "", None).otherwise(c)


def to_date(col: Column) -> Column:
    """Dates arrive as 2025-10-01 from excel, but older files had 10/1/2025."""
    return F.coalesce(F.try_to_date(col, "yyyy-MM-dd"), F.try_to_date(col, "M/d/yyyy"))


def to_amount(col: Column) -> Column:
    """'$85,000.00' -> 85000.0"""
    return F.regexp_replace(col, r"[$,\s]", "").try_cast("double")


def to_int(col: Column) -> Column:
    return to_amount(col).cast("int")


def yes_no(col: Column) -> Column:
    c = F.upper(F.trim(col))
    return F.when(c.isin("Y", "YES"), True).when(c.isin("N", "NO"), False)


def zip5(col: Column) -> Column:
    """'07747-1234' -> '07747'; '7747' (lost its leading zero in excel) -> '07747'."""
    digits = F.regexp_extract(col, r"^(\d{1,5})", 1)
    return F.when(digits == "", None).otherwise(F.lpad(digits, 5, "0"))


def soc_code(col: Column) -> Column:
    """'15-1252.00' -> '15-1252'"""
    c = F.regexp_extract(col, r"(\d{2}-\d{4})", 1)
    return F.when(c == "", None).otherwise(c)


def annualize(amount: Column, unit: Column, unit_to_annual: dict[str, int]) -> Column:
    """Turn an hourly/weekly/monthly wage into a yearly one so wages can be compared."""
    factor = None
    for unit_name, multiplier in unit_to_annual.items():
        cond = F.lower(F.trim(unit)) == unit_name.lower()
        factor = F.when(cond, F.lit(multiplier)) if factor is None else factor.when(cond, F.lit(multiplier))
    return F.round(amount * factor, 2)


def fiscal_year(date_col: Column) -> Column:
    """US federal fiscal year: Oct 2025 belongs to FY2026."""
    return F.when(F.month(date_col) >= 10, F.year(date_col) + 1).otherwise(F.year(date_col))


def apply_aliases(col: Column, aliases: dict[str, str]) -> Column:
    """Map known spelling variants to one name, e.g. 60+ spellings of the same law firm.

    aliases = {regex: canonical name}, checked in order; no match keeps the original.
    """
    out = col
    for pattern, canonical in reversed(list(aliases.items())):
        out = F.when(col.rlike(pattern), F.lit(canonical)).otherwise(out)
    return out
