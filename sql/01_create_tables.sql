SET XACT_ABORT ON;
IF SCHEMA_ID('gold') IS NULL EXEC('CREATE SCHEMA gold');
IF SCHEMA_ID('stg') IS NULL EXEC('CREATE SCHEMA stg');
GO
IF OBJECT_ID('gold.Batch','U') IS NULL
CREATE TABLE gold.Batch (
    batch_id varchar(4) PRIMARY KEY CHECK(batch_id IN ('DAY1','DAY2','DAY3')),
    run_id uniqueidentifier UNIQUE NOT NULL,
    loaded_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID('gold.Audit','U') IS NULL
CREATE TABLE gold.Audit (
    run_id uniqueidentifier NOT NULL, batch_id varchar(4) NOT NULL,
    target varchar(40) NOT NULL, received int NOT NULL,
    inserted_count int NOT NULL DEFAULT 0, updated_count int NOT NULL DEFAULT 0,
    deleted_count int NOT NULL DEFAULT 0, rejected int NOT NULL DEFAULT 0,
    started_at datetime2 NOT NULL, ended_at datetime2, active_count bigint,
    status varchar(12) NOT NULL, error_message nvarchar(500),
    PRIMARY KEY(run_id,target)
);

-- One immutable source snapshot per affected target and attempt.
IF OBJECT_ID('gold.Rejection','U') IS NULL
CREATE TABLE gold.Rejection (
    run_id uniqueidentifier NOT NULL,
    target varchar(40) NOT NULL,
    reason nvarchar(500) NOT NULL,
    row_details nvarchar(max) NOT NULL CHECK (ISJSON(row_details)=1),
    original_parquet varbinary(max) NOT NULL,
    recorded_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
    PRIMARY KEY(run_id,target),
    FOREIGN KEY(run_id,target) REFERENCES gold.Audit(run_id,target)
);

-- No automatic membership. Only explicitly approved identities see evidence.
IF DATABASE_PRINCIPAL_ID('gold_reviewer') IS NULL
    CREATE ROLE gold_reviewer AUTHORIZATION dbo;
IF DATABASE_PRINCIPAL_ID('gold_custodian') IS NULL
    CREATE ROLE gold_custodian AUTHORIZATION dbo;
GRANT SELECT ON OBJECT::gold.Rejection TO gold_reviewer;
GRANT SELECT ON OBJECT::gold.Audit TO gold_reviewer;
DENY INSERT, UPDATE, DELETE ON OBJECT::gold.Rejection TO gold_reviewer;
GRANT DELETE ON OBJECT::gold.Rejection TO gold_custodian;
DENY SELECT, INSERT, UPDATE ON OBJECT::gold.Rejection TO gold_custodian;
GO
IF OBJECT_ID('gold.CanReviewEvidence','IF') IS NULL
    EXEC(N'CREATE FUNCTION gold.CanReviewEvidence(@run uniqueidentifier)
           RETURNS TABLE WITH SCHEMABINDING AS RETURN
           SELECT 1 AS allowed WHERE @run IS NOT NULL AND
             (IS_MEMBER(''gold_reviewer'')=1 OR IS_MEMBER(''gold_custodian'')=1)');
GO
IF NOT EXISTS (SELECT 1 FROM sys.security_policies
               WHERE schema_id=SCHEMA_ID('gold') AND name='RejectionAccess')
    EXEC(N'CREATE SECURITY POLICY gold.RejectionAccess
           ADD FILTER PREDICATE gold.CanReviewEvidence(run_id) ON gold.Rejection
           WITH (STATE=ON)');
ELSE
    EXEC(N'ALTER SECURITY POLICY gold.RejectionAccess WITH (STATE=ON)');
GO

IF OBJECT_ID('stg.Dim_Date','U') IS NULL
CREATE TABLE stg.Dim_Date (
    batch_id varchar(4) NOT NULL, date_key int NOT NULL,
    [full_date] date NOT NULL,
    [day] tinyint NULL,
    [month] tinyint NULL,
    [quarter] tinyint NULL,
    [year] smallint NULL,
    [week] tinyint NULL,
    [day_name] nvarchar(20) NULL,
    PRIMARY KEY(batch_id,full_date)
);
IF OBJECT_ID('gold.Dim_Date','U') IS NULL
CREATE TABLE gold.Dim_Date (
    date_key int PRIMARY KEY,
    [full_date] date NOT NULL,
    [day] tinyint NULL,
    [month] tinyint NULL,
    [quarter] tinyint NULL,
    [year] smallint NULL,
    [week] tinyint NULL,
    [day_name] nvarchar(20) NULL,
    UNIQUE(full_date)
);
IF NOT EXISTS (SELECT 1 FROM gold.Dim_Date WHERE date_key=-1)
BEGIN
    INSERT gold.Dim_Date(date_key,full_date) VALUES(-1,'00010101');
END;

IF OBJECT_ID('stg.Dim_Vehicle','U') IS NULL
CREATE TABLE stg.Dim_Vehicle (
    batch_id varchar(4) NOT NULL,
    [vin] varchar(17) NOT NULL,
    [model_code] varchar(40) NULL,
    [model_name] nvarchar(120) NULL,
    [variant] nvarchar(100) NULL,
    [engine_type] nvarchar(100) NULL,
    [fuel_type] nvarchar(60) NULL,
    [model_year] smallint NULL,
    PRIMARY KEY(batch_id,vin)
);
IF OBJECT_ID('gold.Dim_Vehicle','U') IS NULL
CREATE TABLE gold.Dim_Vehicle (
    vehicle_key int IDENTITY(1,1) PRIMARY KEY,
    [vin] varchar(17) NOT NULL,
    [model_code] varchar(40) NULL,
    [model_name] nvarchar(120) NULL,
    [variant] nvarchar(100) NULL,
    [engine_type] nvarchar(100) NULL,
    [fuel_type] nvarchar(60) NULL,
    [model_year] smallint NULL,
    UNIQUE(vin)
);
IF NOT EXISTS (SELECT 1 FROM gold.Dim_Vehicle WHERE vehicle_key=-1)
BEGIN
    SET IDENTITY_INSERT gold.Dim_Vehicle ON;
    INSERT gold.Dim_Vehicle(vehicle_key,vin) VALUES(-1,'UNKNOWN');
    SET IDENTITY_INSERT gold.Dim_Vehicle OFF;
END;

IF OBJECT_ID('stg.Dim_Plant','U') IS NULL
CREATE TABLE stg.Dim_Plant (
    batch_id varchar(4) NOT NULL,
    [plant_code] varchar(40) NOT NULL,
    [plant_name] nvarchar(150) NULL,
    [city] nvarchar(100) NULL,
    [state] nvarchar(100) NULL,
    [country] nvarchar(100) NULL,
    [daily_capacity_units] int NULL,
    PRIMARY KEY(batch_id,plant_code)
);
IF OBJECT_ID('gold.Dim_Plant','U') IS NULL
CREATE TABLE gold.Dim_Plant (
    plant_key int IDENTITY(1,1) PRIMARY KEY,
    [plant_code] varchar(40) NOT NULL,
    [plant_name] nvarchar(150) NULL,
    [city] nvarchar(100) NULL,
    [state] nvarchar(100) NULL,
    [country] nvarchar(100) NULL,
    [daily_capacity_units] int NULL,
    UNIQUE(plant_code)
);
IF NOT EXISTS (SELECT 1 FROM gold.Dim_Plant WHERE plant_key=-1)
BEGIN
    SET IDENTITY_INSERT gold.Dim_Plant ON;
    INSERT gold.Dim_Plant(plant_key,plant_code) VALUES(-1,'UNKNOWN');
    SET IDENTITY_INSERT gold.Dim_Plant OFF;
END;

IF OBJECT_ID('stg.Dim_Dealer','U') IS NULL
CREATE TABLE stg.Dim_Dealer (
    batch_id varchar(4) NOT NULL,
    [dealer_code] varchar(40) NOT NULL,
    [dealer_name] nvarchar(150) NULL,
    [region] nvarchar(80) NULL,
    [city] nvarchar(100) NULL,
    [state] nvarchar(100) NULL,
    PRIMARY KEY(batch_id,dealer_code)
);
IF OBJECT_ID('gold.Dim_Dealer','U') IS NULL
CREATE TABLE gold.Dim_Dealer (
    dealer_key int IDENTITY(1,1) PRIMARY KEY,
    [dealer_code] varchar(40) NOT NULL,
    [dealer_name] nvarchar(150) NULL,
    [region] nvarchar(80) NULL,
    [city] nvarchar(100) NULL,
    [state] nvarchar(100) NULL,
    UNIQUE(dealer_code)
);
IF NOT EXISTS (SELECT 1 FROM gold.Dim_Dealer WHERE dealer_key=-1)
BEGIN
    SET IDENTITY_INSERT gold.Dim_Dealer ON;
    INSERT gold.Dim_Dealer(dealer_key,dealer_code) VALUES(-1,'UNKNOWN');
    SET IDENTITY_INSERT gold.Dim_Dealer OFF;
END;

IF OBJECT_ID('stg.Dim_Defect','U') IS NULL
CREATE TABLE stg.Dim_Defect (
    batch_id varchar(4) NOT NULL,
    [defect_code] varchar(40) NOT NULL,
    [defect_category] nvarchar(100) NULL,
    [severity] nvarchar(40) NULL,
    [defect_description] nvarchar(300) NULL,
    PRIMARY KEY(batch_id,defect_code)
);
IF OBJECT_ID('gold.Dim_Defect','U') IS NULL
CREATE TABLE gold.Dim_Defect (
    defect_key int IDENTITY(1,1) PRIMARY KEY,
    [defect_code] varchar(40) NOT NULL,
    [defect_category] nvarchar(100) NULL,
    [severity] nvarchar(40) NULL,
    [defect_description] nvarchar(300) NULL,
    UNIQUE(defect_code)
);
IF NOT EXISTS (SELECT 1 FROM gold.Dim_Defect WHERE defect_key=-1)
BEGIN
    SET IDENTITY_INSERT gold.Dim_Defect ON;
    INSERT gold.Dim_Defect(defect_key,defect_code) VALUES(-1,'UNKNOWN');
    SET IDENTITY_INSERT gold.Dim_Defect OFF;
END;
IF NOT EXISTS (SELECT 1 FROM gold.Dim_Defect WHERE defect_code='NONE')
    INSERT gold.Dim_Defect(defect_code,defect_description) VALUES('NONE','No Defect');

IF OBJECT_ID('stg.Fact_Production','U') IS NULL
CREATE TABLE stg.Fact_Production (
    batch_id varchar(4) NOT NULL, change_timestamp datetime2(7) NOT NULL,
    operation varchar(6) NOT NULL CHECK(operation IN ('INSERT','UPDATE','DELETE')),
    production_order_id varchar(60) NOT NULL,
    vin varchar(17) NOT NULL,
    plant_code varchar(40) NOT NULL,
    completion_date date NOT NULL,
    units_produced int NOT NULL,
    actual_hours decimal(16,4) NOT NULL,
    rework_hours decimal(16,4) NULL,
    defect_count int NULL,
    primary_defect_code varchar(40) NULL,
    first_pass_flag bit NULL,
    inspection_available bit NOT NULL,
    PRIMARY KEY(batch_id, production_order_id, vin, change_timestamp)
);
IF OBJECT_ID('gold.Fact_Production','U') IS NULL
CREATE TABLE gold.Fact_Production (
    batch_id varchar(4) NOT NULL, change_timestamp datetime2(7) NOT NULL,
    operation varchar(6) NOT NULL CHECK(operation IN ('INSERT','UPDATE','DELETE')),
    is_deleted bit NOT NULL,
    date_key int NOT NULL REFERENCES gold.Dim_Date(date_key),
    vehicle_key int NOT NULL REFERENCES gold.Dim_Vehicle(vehicle_key),
    plant_key int NOT NULL REFERENCES gold.Dim_Plant(plant_key),
    defect_key int NOT NULL REFERENCES gold.Dim_Defect(defect_key),
    production_order_id varchar(60) NOT NULL,
    vin varchar(17) NOT NULL,
    plant_code varchar(40) NOT NULL,
    completion_date date NOT NULL,
    units_produced int NOT NULL,
    actual_hours decimal(16,4) NOT NULL,
    rework_hours decimal(16,4) NULL,
    defect_count int NULL,
    primary_defect_code varchar(40) NULL,
    first_pass_flag bit NULL,
    inspection_available bit NOT NULL,
    PRIMARY KEY(production_order_id, vin)
);

IF OBJECT_ID('stg.Fact_Sales','U') IS NULL
CREATE TABLE stg.Fact_Sales (
    batch_id varchar(4) NOT NULL, change_timestamp datetime2(7) NOT NULL,
    operation varchar(6) NOT NULL CHECK(operation IN ('INSERT','UPDATE','DELETE')),
    invoice_id varchar(60) NOT NULL,
    invoice_line_no int NOT NULL,
    vin varchar(17) NOT NULL,
    dealer_code varchar(40) NOT NULL,
    invoice_date date NOT NULL,
    units_sold int NOT NULL,
    gross_amount decimal(19,4) NOT NULL,
    discount_amount decimal(19,4) NOT NULL,
    net_sales_amount decimal(19,4) NOT NULL,
    currency varchar(3) NOT NULL,
    PRIMARY KEY(batch_id, invoice_id, invoice_line_no, change_timestamp)
);
IF OBJECT_ID('gold.Fact_Sales','U') IS NULL
CREATE TABLE gold.Fact_Sales (
    batch_id varchar(4) NOT NULL, change_timestamp datetime2(7) NOT NULL,
    operation varchar(6) NOT NULL CHECK(operation IN ('INSERT','UPDATE','DELETE')),
    is_deleted bit NOT NULL,
    date_key int NOT NULL REFERENCES gold.Dim_Date(date_key),
    vehicle_key int NOT NULL REFERENCES gold.Dim_Vehicle(vehicle_key),
    dealer_key int NOT NULL REFERENCES gold.Dim_Dealer(dealer_key),
    invoice_id varchar(60) NOT NULL,
    invoice_line_no int NOT NULL,
    vin varchar(17) NOT NULL,
    dealer_code varchar(40) NOT NULL,
    invoice_date date NOT NULL,
    units_sold int NOT NULL,
    gross_amount decimal(19,4) NOT NULL,
    discount_amount decimal(19,4) NOT NULL,
    net_sales_amount decimal(19,4) NOT NULL,
    currency varchar(3) NOT NULL,
    PRIMARY KEY(invoice_id, invoice_line_no)
);
GO
