-- Warehouse tables. Safe to re-run: nothing is dropped.
--   stg.*  landing tables Spark writes into (truncated every load)
--   dw.*   the star schema Power BI reads
--   rpt.*  reporting views (03_views.sql)

IF SCHEMA_ID('stg') IS NULL EXEC('CREATE SCHEMA stg');
IF SCHEMA_ID('dw')  IS NULL EXEC('CREATE SCHEMA dw');
IF SCHEMA_ID('rpt') IS NULL EXEC('CREATE SCHEMA rpt');
GO

-------------------------------------------------------------------------------
-- dimensions
-------------------------------------------------------------------------------
IF OBJECT_ID('dw.dim_employer') IS NULL
CREATE TABLE dw.dim_employer (
    employer_sk          BIGINT         NOT NULL CONSTRAINT pk_dim_employer PRIMARY KEY,
    employer_key         NVARCHAR(300)  NOT NULL,
    employer_name        NVARCHAR(300)  NULL,
    employer_city        NVARCHAR(100)  NULL,
    employer_state       NVARCHAR(10)   NULL,
    employer_postal_code CHAR(5)        NULL,
    naics_code           VARCHAR(10)    NULL,
    h1b_dependent        BIT            NULL,
    willful_violator     BIT            NULL,
    attr_hash            CHAR(64)       NOT NULL,
    valid_from           DATE           NOT NULL,
    valid_to             DATE           NULL,
    is_current           BIT            NOT NULL,
    loaded_at            DATETIME2(0)   NOT NULL CONSTRAINT df_dim_employer_loaded DEFAULT SYSUTCDATETIME()
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dim_employer_current')
    -- filtered index: lookups almost always want the current version
    CREATE INDEX ix_dim_employer_current ON dw.dim_employer (employer_key) WHERE is_current = 1;
GO

IF OBJECT_ID('dw.dim_occupation') IS NULL
CREATE TABLE dw.dim_occupation (
    soc_code        VARCHAR(7)     NOT NULL CONSTRAINT pk_dim_occupation PRIMARY KEY,
    soc_title       NVARCHAR(200)  NULL,
    soc_major_group CHAR(2)        NULL
);

IF OBJECT_ID('dw.dim_state') IS NULL
CREATE TABLE dw.dim_state (
    state_code CHAR(2)       NOT NULL CONSTRAINT pk_dim_state PRIMARY KEY,
    state_name NVARCHAR(50)  NOT NULL,
    region     NVARCHAR(20)  NOT NULL,
    division   NVARCHAR(30)  NOT NULL
);

IF OBJECT_ID('dw.dim_date') IS NULL
CREATE TABLE dw.dim_date (
    date_key       INT          NOT NULL CONSTRAINT pk_dim_date PRIMARY KEY,
    [date]         DATE         NOT NULL,
    [year]         SMALLINT     NOT NULL,
    [month]        TINYINT      NOT NULL,
    month_name     CHAR(3)      NOT NULL,
    [quarter]      TINYINT      NOT NULL,
    fiscal_year    SMALLINT     NOT NULL,
    fiscal_quarter TINYINT      NOT NULL,
    day_name       CHAR(3)      NOT NULL
);
GO

-------------------------------------------------------------------------------
-- fact
-------------------------------------------------------------------------------
IF OBJECT_ID('dw.fact_lca') IS NULL
CREATE TABLE dw.fact_lca (
    case_number            VARCHAR(40)    NOT NULL CONSTRAINT pk_fact_lca PRIMARY KEY,
    employer_sk            BIGINT         NOT NULL CONSTRAINT fk_fact_employer REFERENCES dw.dim_employer (employer_sk),
    soc_code               VARCHAR(7)     NULL,
    worksite_state         VARCHAR(10)    NULL,
    received_date_key      INT            NULL,
    decision_date_key      INT            NOT NULL CONSTRAINT fk_fact_decision_date REFERENCES dw.dim_date (date_key),
    fiscal_year            SMALLINT       NOT NULL,
    case_status            VARCHAR(30)    NOT NULL,
    is_certified           BIT            NOT NULL,
    is_denied              BIT            NOT NULL,
    visa_class             VARCHAR(30)    NULL,
    pw_wage_level          VARCHAR(5)     NULL,
    full_time              BIT            NULL,
    worker_positions       INT            NULL,
    wage_from_annual       DECIMAL(12, 2) NULL,
    prevailing_wage_annual DECIMAL(12, 2) NULL,
    wage_premium_pct       DECIMAL(9, 4)  NULL,
    processing_days        INT            NULL,
    has_agent              BIT            NULL,
    law_firm_name          NVARCHAR(300)  NULL,
    loaded_at              DATETIME2(0)   NOT NULL CONSTRAINT df_fact_lca_loaded DEFAULT SYSUTCDATETIME()
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_lca_employer')
    CREATE INDEX ix_fact_lca_employer ON dw.fact_lca (employer_sk) INCLUDE (fiscal_year, is_certified);
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_lca_decision')
    CREATE INDEX ix_fact_lca_decision ON dw.fact_lca (decision_date_key);
GO

IF OBJECT_ID('dw.load_log') IS NULL
CREATE TABLE dw.load_log (
    load_id    INT IDENTITY   NOT NULL CONSTRAINT pk_load_log PRIMARY KEY,
    table_name SYSNAME        NOT NULL,
    inserted   INT            NOT NULL,
    updated    INT            NOT NULL,
    loaded_at  DATETIME2(0)   NOT NULL CONSTRAINT df_load_log_loaded DEFAULT SYSUTCDATETIME()
);
GO

-------------------------------------------------------------------------------
-- staging: same columns, no keys, Spark truncates and refills these
-------------------------------------------------------------------------------
IF OBJECT_ID('stg.dim_employer') IS NULL
    SELECT TOP 0 employer_sk, employer_key, employer_name, employer_city, employer_state, employer_postal_code,
                 naics_code, h1b_dependent, willful_violator, attr_hash, valid_from, valid_to, is_current
    INTO stg.dim_employer FROM dw.dim_employer;
IF OBJECT_ID('stg.dim_occupation') IS NULL SELECT TOP 0 * INTO stg.dim_occupation FROM dw.dim_occupation;
IF OBJECT_ID('stg.dim_state')      IS NULL SELECT TOP 0 * INTO stg.dim_state      FROM dw.dim_state;
IF OBJECT_ID('stg.dim_date')       IS NULL SELECT TOP 0 * INTO stg.dim_date       FROM dw.dim_date;
IF OBJECT_ID('stg.fact_lca')       IS NULL
    SELECT TOP 0 case_number, employer_sk, soc_code, worksite_state, received_date_key, decision_date_key,
                 fiscal_year, case_status, is_certified, is_denied, visa_class, pw_wage_level, full_time,
                 worker_positions, wage_from_annual, prevailing_wage_annual, wage_premium_pct, processing_days,
                 has_agent, law_firm_name
    INTO stg.fact_lca FROM dw.fact_lca;
GO
