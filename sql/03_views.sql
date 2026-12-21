-- Reporting views. Power BI can use the dw tables directly; these answer the
-- questions that are easier in SQL than in DAX (rankings, year-over-year, shares).

-- Employers ranked by filings each fiscal year, with year-over-year change.
CREATE OR ALTER VIEW rpt.v_employer_yearly
AS
WITH yearly AS (
    SELECT e.employer_key,
           f.fiscal_year,
           COUNT(*)                                          AS filings,
           SUM(CAST(f.is_certified AS INT))                  AS certified,
           SUM(CAST(f.is_denied AS INT))                     AS denied,
           AVG(f.wage_from_annual)                           AS avg_annual_wage
    FROM dw.fact_lca f
    JOIN dw.dim_employer e ON e.employer_sk = f.employer_sk
    GROUP BY e.employer_key, f.fiscal_year
)
SELECT y.employer_key,
       cur.employer_name,
       cur.employer_state,
       y.fiscal_year,
       y.filings,
       y.certified,
       y.denied,
       CAST(y.certified * 1.0 / NULLIF(y.filings, 0) AS DECIMAL(5, 4))                AS certification_rate,
       CAST(y.avg_annual_wage AS DECIMAL(12, 2))                                      AS avg_annual_wage,
       RANK() OVER (PARTITION BY y.fiscal_year ORDER BY y.filings DESC)               AS filings_rank,
       LAG(y.filings) OVER (PARTITION BY y.employer_key ORDER BY y.fiscal_year)       AS prior_year_filings,
       CAST((y.filings - LAG(y.filings) OVER (PARTITION BY y.employer_key ORDER BY y.fiscal_year)) * 1.0
            / NULLIF(LAG(y.filings) OVER (PARTITION BY y.employer_key ORDER BY y.fiscal_year), 0)
            AS DECIMAL(9, 4))                                                         AS yoy_change
FROM yearly y
JOIN dw.dim_employer cur ON cur.employer_key = y.employer_key AND cur.is_current = 1;
GO

-- Which law firms file the most LCAs, and their share of all represented filings.
CREATE OR ALTER VIEW rpt.v_law_firm_share
AS
WITH firms AS (
    -- law_firm_name is already normalized in silver ("Fragomen, Del Rey ... LLP" -> "FRAGOMEN DEL REY ...")
    SELECT f.law_firm_name                    AS law_firm,
           f.fiscal_year,
           COUNT(*)                           AS filings,
           COUNT(DISTINCT e.employer_key)     AS client_employers
    FROM dw.fact_lca f
    JOIN dw.dim_employer e ON e.employer_sk = f.employer_sk
    WHERE f.law_firm_name IS NOT NULL
    GROUP BY f.law_firm_name, f.fiscal_year
)
SELECT law_firm,
       fiscal_year,
       filings,
       client_employers,
       CAST(filings * 1.0 / SUM(filings) OVER (PARTITION BY fiscal_year) AS DECIMAL(7, 6)) AS share_of_filings,
       DENSE_RANK() OVER (PARTITION BY fiscal_year ORDER BY filings DESC)                   AS firm_rank
FROM firms;
GO

-- Median and percentile wages per occupation and wage level.
CREATE OR ALTER VIEW rpt.v_occupation_wages
AS
SELECT DISTINCT
       o.soc_code,
       o.soc_title,
       f.fiscal_year,
       f.pw_wage_level,
       COUNT(*) OVER (PARTITION BY o.soc_code, f.fiscal_year, f.pw_wage_level) AS filings,
       PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY f.wage_from_annual)
           OVER (PARTITION BY o.soc_code, f.fiscal_year, f.pw_wage_level)      AS wage_p25,
       PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY f.wage_from_annual)
           OVER (PARTITION BY o.soc_code, f.fiscal_year, f.pw_wage_level)      AS wage_median,
       PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY f.wage_from_annual)
           OVER (PARTITION BY o.soc_code, f.fiscal_year, f.pw_wage_level)      AS wage_p75
FROM dw.fact_lca f
JOIN dw.dim_occupation o ON o.soc_code = f.soc_code
WHERE f.wage_from_annual BETWEEN 10000 AND 2000000
  AND f.full_time = 1;
GO

-- Monthly filings with a running total through each fiscal year and a 3-month moving average.
CREATE OR ALTER VIEW rpt.v_monthly_filings
AS
WITH monthly AS (
    SELECT d.fiscal_year, d.[year], d.[month], d.month_name,
           COUNT(*)                         AS filings,
           SUM(CAST(f.is_certified AS INT)) AS certified,
           AVG(CAST(f.processing_days AS DECIMAL(9, 2))) AS avg_processing_days
    FROM dw.fact_lca f
    JOIN dw.dim_date d ON d.date_key = f.decision_date_key
    GROUP BY d.fiscal_year, d.[year], d.[month], d.month_name
)
SELECT fiscal_year, [year], [month], month_name, filings, certified,
       CAST(avg_processing_days AS DECIMAL(9, 2)) AS avg_processing_days,
       SUM(filings) OVER (PARTITION BY fiscal_year ORDER BY [year], [month]
                          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS fiscal_ytd_filings,
       AVG(filings) OVER (ORDER BY [year], [month]
                          ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)        AS moving_avg_3m
FROM monthly;
GO
