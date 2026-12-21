# H-1B LCA lakehouse

A local lakehouse over the U.S. Department of Labor's public H-1B data: two fiscal years of
Labor Condition Applications (Oct 2024 to Sep 2026, about 1.14 million cases), loaded quarter by
quarter through bronze, silver and gold Delta tables, and served from a SQL Server star schema
to Power BI.

Every LCA is an employer telling the government "we want to hire this person, for this job, at this
wage, in this place", so the data answers questions like which employers file the most, what each
occupation pays at each wage level, how long certification takes, and which law firms file the
filings (Fragomen is first by a wide margin).

```
 DOL xlsx files            Delta Lake (PySpark)                          SQL Server 2022          Power BI
 one per quarter    ->  bronze  ->  silver  ->  gold   --JDBC-->  stg.*  --T-SQL MERGE-->  dw.*  ->  report
 + us_states.csv        raw text    clean,      star                                 rpt.* views
                                    1 row/case  schema
                         \_____________ _control: file log, watermarks, DQ results _____________/
```

## What's in it

- **Metadata-driven ingestion.** Sources, file patterns, wage-unit multipliers, SCD columns and
  law firm aliases live in `config/pipeline.yml`, not in code.
- **Incremental loads.** A file log skips files already loaded, and each layer keeps a watermark,
  so a new quarter only processes the new quarter.
- **Medallion layers.** Bronze keeps every source column as text. Silver has one typed, cleaned row per case,
  upserted with a Delta MERGE and a row hash. Gold is a star schema.
- **SCD Type 2** employer dimension, with a point-in-time join from the fact on the decision date.
- **SQL Server warehouse** loaded through staging tables and T-SQL stored procedures (MERGE, `OUTPUT $action`,
  TRY/CATCH in one transaction), with reporting views that use window functions.
- **Data quality gate.** Nine checks run before the warehouse load, and a failing check stops the pipeline.
  Unusable rows go to a rejects table with a reason.
- **Tests and CI.** pytest on small hand-made data, plus ruff, run in GitHub Actions on every push.

## Running it (macOS)

Needs Docker, Java 17 and Python 3.11+.

```bash
brew install openjdk@17
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env               # set a strong SQL_PASSWORD
docker compose up -d               # SQL Server 2022 (runs under Rosetta on Apple Silicon)
python -m lakehouse init-warehouse # database, tables, procedures, views

./scripts/download_lca.sh          # ~730 MB of xlsx into data/landing
python -m lakehouse run            # bronze -> silver -> gold -> quality -> warehouse
python -m lakehouse status         # files loaded and watermarks
```

To see the incremental behaviour, download one quarter at a time
(`./scripts/download_lca.sh FY2026_Q1`) and run after each one.

Run a single layer with `python -m lakehouse run --steps silver gold`.

Tests: `pytest` (about a minute; no data download needed).

## Layers

| Layer | Table(s) | Notes |
| --- | --- | --- |
| bronze | `lca_disclosure`, `ref_state` | All columns as text, plus `_source_file`, `_batch_id` and `_ingested_at`. Files are read in 100k-row chunks. `mergeSchema` handles new columns (96 in FY2024, 98 from FY2025) |
| silver | `lca_case`, `lca_case_rejects`, `ref_state` | Types, cleaned names, wages annualized (hour x 2080 and so on), federal fiscal year. MERGE on `case_number`, updating only when the row hash changed and the decision is newer |
| gold | `fact_lca`, `dim_employer` (SCD2), `dim_occupation`, `dim_state`, `dim_date` | Only cases changed since the last gold run are processed |
| warehouse | `dw.*`, `rpt.*` in `h1b_dw` | Dims are sent in full, the fact only with rows changed since the last warehouse load |

## Numbers from the real run

Run on a 4-core, 16 GB machine; expect different timings on a laptop.

| Run | Rows read | New cases | Changed cases | New employer versions | Time, end to end |
| --- | ---: | ---: | ---: | ---: | ---: |
| Initial load, FY2025 Q1-Q4 | 596,552 | 594,820 | 0 | 0 | 4.1 min |
| FY2026 Q1 | 82,477 | 79,626 | 2,851 | 1,652 | 2.0 min |
| FY2026 Q2 | 121,912 | 118,533 | 3,379 | 2,119 | 2.4 min |
| FY2026 Q3 | 230,263 | 227,815 | 2,448 | 3,789 | 2.7 min |
| FY2026 Q4 | 119,207 | 116,383 | 2,824 | 2,354 | 2.4 min |

- End state: 1,137,177 cases, 98,226 employers (108,140 employer versions), 615 occupations.
- Rebuilding the lake from all 8 files at once takes 5.3 minutes (without the SQL Server load), against
  about 2.5 minutes end to end for a new quarter. The gap grows with every quarter of history.
- Running the pipeline again with no new file is a no-op: every step logs "nothing new" and exits.
- One row was rejected (no employer name). 1,740 wages fail the $10k-$2M sanity range and are flagged.

A few results from the warehouse (FY2026):

- Fragomen is the #1 law firm on LCAs, on 77,314 filings (18.7% of filings that name a law firm) for
  about 3,500 employers. Berry Appleman & Leiden is second at 9.6%.
- 99.5% of decided LCAs are certified; the median case is decided 7 days after it's filed.
- Median Data Scientist wage by level: $89k (I), $110k (II), $140k (III), $171k (IV).

## Things I found in the data

- **The same case shows up in more than one file.** About 1% of cases come back in a later quarter with a new
  status (usually certified and then withdrawn). That's why silver is a MERGE, not an append.
- **Law firms can't spell their own name.** The raw data has 138 spellings of Fragomen alone ("...LOEWY,LLP",
  "FRAGOMEN - SAN DIEGO", "DEL RAY"...). Name cleaning plus a regex alias table in the config fixes the big firms.
- **A lot of SCD2 churn was noise.** On the first real run, NAICS codes flipping between filings from the same
  employer (51319 / 513120 / 5111) and blank `willful_violator` answers were behind many new employer versions.
  Those two columns are now kept on the dimension but don't open a new version, which cut new versions by a
  third (14,615 to 9,914). Most of what's left is `h1b_dependent` going between "N" and blank; carrying the last
  known answer forward is the next fix.
- **Some wages are clearly typos.** About 0.15% of rows annualize to under $10k or over $2M (an hourly rate
  entered with a "Year" unit, for example). They're flagged by a warn-level check and left out of the wage view.

## Project layout

```
config/pipeline.yml     sources and rules
lakehouse/              bronze.py silver.py gold.py quality.py warehouse.py control.py transforms.py
sql/                    01_tables.sql 02_procedures.sql 03_views.sql
tests/                  unit tests (pytest)
powerbi/README.md       report model, DAX measures, row-level security
scripts/download_lca.sh DOL downloads
```

## Next steps

- Port to Microsoft Fabric: bronze/silver/gold as Lakehouse tables (same Delta format), the PySpark modules as
  notebooks, the run order as a Data Factory pipeline, and the warehouse as a Fabric Warehouse
  with the same T-SQL.
- Fuzzy matching for employer names (currently exact match after cleaning).
- Schedule it: DOL publishes a new file each quarter.

Data: [DOL OFLC performance data](https://www.dol.gov/agencies/eta/foreign-labor/performance), public domain.
