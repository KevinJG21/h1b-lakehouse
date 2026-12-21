-- Load procedures: Spark fills stg.*, then one call to dw.usp_load_all moves it into dw.*
-- inside a single transaction. If any step fails, nothing is half-loaded.

CREATE OR ALTER PROCEDURE dw.usp_merge_reference
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @changes TABLE (table_name SYSNAME, action NVARCHAR(10));

    MERGE dw.dim_occupation AS t
    USING stg.dim_occupation AS s ON t.soc_code = s.soc_code
    WHEN MATCHED AND (ISNULL(t.soc_title, '') <> ISNULL(s.soc_title, '')) THEN
        UPDATE SET t.soc_title = s.soc_title, t.soc_major_group = s.soc_major_group
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (soc_code, soc_title, soc_major_group) VALUES (s.soc_code, s.soc_title, s.soc_major_group)
    OUTPUT 'dim_occupation', $action INTO @changes;

    MERGE dw.dim_state AS t
    USING stg.dim_state AS s ON t.state_code = s.state_code
    WHEN MATCHED AND (t.state_name <> s.state_name OR t.region <> s.region OR t.division <> s.division) THEN
        UPDATE SET t.state_name = s.state_name, t.region = s.region, t.division = s.division
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (state_code, state_name, region, division) VALUES (s.state_code, s.state_name, s.region, s.division)
    OUTPUT 'dim_state', $action INTO @changes;

    -- dates never change, only new ones get added
    INSERT INTO dw.dim_date
    SELECT s.* FROM stg.dim_date s
    WHERE NOT EXISTS (SELECT 1 FROM dw.dim_date d WHERE d.date_key = s.date_key);

    INSERT INTO dw.load_log (table_name, inserted, updated)
    SELECT table_name, SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END)
    FROM @changes GROUP BY table_name;
END;
GO

CREATE OR ALTER PROCEDURE dw.usp_merge_dim_employer
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @changes TABLE (action NVARCHAR(10));

    -- SCD2 history is already worked out in the lakehouse, so here a row's key never changes.
    -- An existing version only gets updated when it's closed (valid_to / is_current flip).
    MERGE dw.dim_employer AS t
    USING stg.dim_employer AS s ON t.employer_sk = s.employer_sk
    WHEN MATCHED AND (t.is_current <> s.is_current
                      OR ISNULL(t.valid_to, '9999-12-31') <> ISNULL(s.valid_to, '9999-12-31')) THEN
        UPDATE SET t.is_current = s.is_current,
                   t.valid_to   = s.valid_to,
                   t.loaded_at  = SYSUTCDATETIME()
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (employer_sk, employer_key, employer_name, employer_city, employer_state, employer_postal_code,
                naics_code, h1b_dependent, willful_violator, attr_hash, valid_from, valid_to, is_current)
        VALUES (s.employer_sk, s.employer_key, s.employer_name, s.employer_city, s.employer_state,
                s.employer_postal_code, s.naics_code, s.h1b_dependent, s.willful_violator, s.attr_hash,
                s.valid_from, s.valid_to, s.is_current)
    OUTPUT $action INTO @changes;

    INSERT INTO dw.load_log (table_name, inserted, updated)
    SELECT 'dim_employer',
           COUNT(CASE WHEN action = 'INSERT' THEN 1 END),
           COUNT(CASE WHEN action = 'UPDATE' THEN 1 END)
    FROM @changes;
END;
GO

CREATE OR ALTER PROCEDURE dw.usp_merge_fact_lca
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @changes TABLE (action NVARCHAR(10));

    -- stg.fact_lca only holds cases that are new or changed since the last load
    MERGE dw.fact_lca AS t
    USING stg.fact_lca AS s ON t.case_number = s.case_number
    WHEN MATCHED THEN
        UPDATE SET t.employer_sk = s.employer_sk, t.soc_code = s.soc_code, t.worksite_state = s.worksite_state,
                   t.received_date_key = s.received_date_key, t.decision_date_key = s.decision_date_key,
                   t.fiscal_year = s.fiscal_year, t.case_status = s.case_status, t.is_certified = s.is_certified,
                   t.is_denied = s.is_denied, t.visa_class = s.visa_class, t.pw_wage_level = s.pw_wage_level,
                   t.full_time = s.full_time, t.worker_positions = s.worker_positions,
                   t.wage_from_annual = s.wage_from_annual, t.prevailing_wage_annual = s.prevailing_wage_annual,
                   t.wage_premium_pct = s.wage_premium_pct, t.processing_days = s.processing_days,
                   t.has_agent = s.has_agent, t.law_firm_name = s.law_firm_name, t.loaded_at = SYSUTCDATETIME()
    WHEN NOT MATCHED BY TARGET THEN
        INSERT (case_number, employer_sk, soc_code, worksite_state, received_date_key, decision_date_key,
                fiscal_year, case_status, is_certified, is_denied, visa_class, pw_wage_level, full_time,
                worker_positions, wage_from_annual, prevailing_wage_annual, wage_premium_pct, processing_days,
                has_agent, law_firm_name)
        VALUES (s.case_number, s.employer_sk, s.soc_code, s.worksite_state, s.received_date_key,
                s.decision_date_key, s.fiscal_year, s.case_status, s.is_certified, s.is_denied, s.visa_class,
                s.pw_wage_level, s.full_time, s.worker_positions, s.wage_from_annual, s.prevailing_wage_annual,
                s.wage_premium_pct, s.processing_days, s.has_agent, s.law_firm_name)
    OUTPUT $action INTO @changes;

    INSERT INTO dw.load_log (table_name, inserted, updated)
    SELECT 'fact_lca',
           COUNT(CASE WHEN action = 'INSERT' THEN 1 END),
           COUNT(CASE WHEN action = 'UPDATE' THEN 1 END)
    FROM @changes;
END;
GO

CREATE OR ALTER PROCEDURE dw.usp_load_all
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    DECLARE @started DATETIME2(0) = SYSUTCDATETIME();

    BEGIN TRY
        BEGIN TRANSACTION;
        -- order matters: the fact has foreign keys to the dimensions
        EXEC dw.usp_merge_reference;
        EXEC dw.usp_merge_dim_employer;
        EXEC dw.usp_merge_fact_lca;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;

    SELECT table_name, inserted, updated
    FROM dw.load_log
    WHERE loaded_at >= @started
    ORDER BY load_id;
END;
GO
