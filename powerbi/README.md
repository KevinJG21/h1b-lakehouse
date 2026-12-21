# Power BI report

The report reads the `dw` star schema in SQL Server. Power BI Desktop is Windows-only,
so this assumes the pipeline runs on the Mac and Power BI runs on a Windows laptop on
the same Wi-Fi.

## 1. Connect

1. On the Mac, find its IP: `ipconfig getifaddr en0` (something like `192.168.1.23`).
2. In Power BI Desktop: **Get data > SQL Server**
   - Server: `192.168.1.23,1433` (comma, not colon)
   - Database: `h1b_dw`
   - Mode: **Import** (1.2M rows imports in about a minute, and visuals are instant)
3. Credentials: **Database** tab, user `sa` and the password from `.env`.
   If it complains about encryption, tick "trust server certificate" or set Encrypt to off for this source.
4. Select `dw.fact_lca`, `dw.dim_employer`, `dw.dim_occupation`, `dw.dim_state`, `dw.dim_date`,
   plus `rpt.v_law_firm_share` and `rpt.v_employer_yearly`.

If the laptop can't reach the Mac (some networks block it), check that Docker shows
`0.0.0.0:1433->1433` in `docker ps` and that the Mac firewall allows incoming connections.

## 2. Model

| From (many) | To (one) | Notes |
| --- | --- | --- |
| `fact_lca[employer_sk]` | `dim_employer[employer_sk]` | points at the employer version valid on the decision date |
| `fact_lca[soc_code]` | `dim_occupation[soc_code]` | |
| `fact_lca[worksite_state]` | `dim_state[state_code]` | carries row-level security |
| `fact_lca[decision_date_key]` | `dim_date[date_key]` | active |
| `fact_lca[received_date_key]` | `dim_date[date_key]` | inactive, use with `USERELATIONSHIP` |

- Mark `dim_date` as the date table (on the `date` column).
- Sort `dim_date[month_name]` by `dim_date[month]`.
- Hide the key columns in report view so people use names, not ids.

## 3. Measures

Put these in a `_Measures` table.

```DAX
Filings = COUNTROWS ( fact_lca )

Certified = CALCULATE ( [Filings], fact_lca[is_certified] = TRUE () )

Denied = CALCULATE ( [Filings], fact_lca[is_denied] = TRUE () )

-- withdrawn cases never got a decision on the merits, so leave them out of the rate
Certification Rate = DIVIDE ( [Certified], [Certified] + [Denied] )

Median Annual Wage =
CALCULATE ( MEDIAN ( fact_lca[wage_from_annual] ), fact_lca[full_time] = TRUE () )

Avg Wage Premium = AVERAGE ( fact_lca[wage_premium_pct] )

Avg Processing Days = AVERAGE ( fact_lca[processing_days] )

Filings PY = CALCULATE ( [Filings], DATEADD ( dim_date[date], -1, YEAR ) )

Filings YoY % = DIVIDE ( [Filings] - [Filings PY], [Filings PY] )

Employers Filing = DISTINCTCOUNT ( fact_lca[employer_sk] )

Filings by Received Date =
CALCULATE ( [Filings], USERELATIONSHIP ( fact_lca[received_date_key], dim_date[date_key] ) )

Fragomen Share of Represented Filings =
DIVIDE (
    CALCULATE ( [Filings], CONTAINSSTRING ( fact_lca[law_firm_name], "FRAGOMEN" ) ),
    CALCULATE ( [Filings], NOT ISBLANK ( fact_lca[law_firm_name] ) )
)
```

## 4. Pages

1. **Overview**: cards for Filings, Certification Rate, Median Annual Wage and Avg Processing Days;
   a line chart of Filings by month; a filled map by worksite state; slicers for fiscal year and visa class.
2. **Employers**: top 20 employers table (Filings, Filings YoY %, Certification Rate, Median Annual Wage)
   with `dim_employer[h1b_dependent]` as a slicer.
3. **Occupations and wages**: Median Annual Wage by `pw_wage_level` for the top 10 occupations,
   and a scatter of Filings vs Median Annual Wage per occupation.
4. **Law firms**: bar chart from `rpt.v_law_firm_share`, top 15 firms by filings, with Fragomen highlighted
   (conditional formatting on the bar colour).

## 5. Row-level security

Regional managers should only see filings for worksites in their region.

1. **Modeling > Manage roles > New**, one role per region: `Northeast`, `South`, `Midwest`, `West`.
2. Table `dim_state`, filter: `[region] = "Northeast"` (and so on).
3. The filter flows from `dim_state` to `fact_lca` through the worksite state relationship.
4. Test it with **Modeling > View as > Northeast**: the map should only light up the Northeast states,
   and the Filings card should drop.

For a real deployment you'd make it dynamic: a small `user_region` table (email, region) and a single role
with the filter `[email] = USERPRINCIPALNAME ()`.
