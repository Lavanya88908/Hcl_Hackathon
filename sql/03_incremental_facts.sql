CREATE OR ALTER PROCEDURE gold.LoadFacts @batch varchar(4), @run uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @actions TABLE(target varchar(40), action_name varchar(10));

    -- Latest after-image per business key. Equal timestamps violate the staging PK.
    ;WITH ranked AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY production_order_id,vin
            ORDER BY change_timestamp DESC) AS rn
        FROM stg.Fact_Production WHERE batch_id=@batch
    )
    MERGE gold.Fact_Production WITH (HOLDLOCK) AS t
    USING (
        -- Preserve the staged image. Unavailable inspections have zero measures
        -- in Gold and remain excluded from inspection-based KPIs.
        SELECT r.*,
            CASE WHEN r.inspection_available=1 THEN r.rework_hours ELSE 0 END AS gold_rework,
            CASE WHEN r.inspection_available=1 THEN r.defect_count ELSE 0 END AS gold_defects,
            CASE WHEN r.inspection_available=1 THEN r.first_pass_flag ELSE 0 END AS gold_pass,
            COALESCE(d0.date_key,-1) AS date_key,
            COALESCE(d1.vehicle_key,-1) AS vehicle_key,
            COALESCE(d2.plant_key,-1) AS plant_key,
            COALESCE(d3.defect_key,-1) AS defect_key
        FROM ranked r
        LEFT JOIN gold.Dim_Date d0 ON d0.full_date=r.completion_date
        LEFT JOIN gold.Dim_Vehicle d1 ON d1.vin=r.vin
        LEFT JOIN gold.Dim_Plant d2 ON d2.plant_code=r.plant_code
        LEFT JOIN gold.Dim_Defect d3 ON d3.defect_code=r.primary_defect_code AND r.inspection_available=1
        WHERE r.rn=1
    ) AS s ON t.production_order_id=s.production_order_id AND t.vin=s.vin
    WHEN MATCHED AND s.change_timestamp>t.change_timestamp
        AND (t.is_deleted=0 OR s.operation='INSERT')
        THEN UPDATE SET
            is_deleted=CASE WHEN s.operation='DELETE' THEN 1 ELSE 0 END,
            batch_id=s.batch_id,
            change_timestamp=s.change_timestamp,
            operation=s.operation,
            date_key=s.date_key,
            vehicle_key=s.vehicle_key,
            plant_key=s.plant_key,
            defect_key=s.defect_key,
            plant_code=s.plant_code,
            completion_date=s.completion_date,
            units_produced=s.units_produced,
            actual_hours=s.actual_hours,
            rework_hours=s.gold_rework,
            defect_count=s.gold_defects,
            primary_defect_code=s.primary_defect_code,
            first_pass_flag=s.gold_pass,
            inspection_available=s.inspection_available
    WHEN NOT MATCHED AND s.operation='INSERT' THEN INSERT (
        is_deleted,batch_id,change_timestamp,operation,date_key,vehicle_key,plant_key,defect_key,production_order_id,vin,plant_code,completion_date,units_produced,actual_hours,rework_hours,defect_count,primary_defect_code,first_pass_flag,inspection_available)
        VALUES (0,s.batch_id,s.change_timestamp,s.operation,s.date_key,s.vehicle_key,s.plant_key,s.defect_key,s.production_order_id,s.vin,s.plant_code,s.completion_date,s.units_produced,s.actual_hours,s.gold_rework,s.gold_defects,s.primary_defect_code,s.gold_pass,s.inspection_available)
    OUTPUT 'Fact_Production', CASE WHEN s.operation='DELETE' THEN 'DELETE'
        WHEN deleted.is_deleted=1 THEN 'INSERT' ELSE $action END INTO @actions;

    UPDATE gold.Audit SET active_count=(SELECT COUNT_BIG(*) FROM gold.Fact_Production WHERE is_deleted=0)
    WHERE run_id=@run AND target='Fact_Production';

    -- Latest after-image per business key. Equal timestamps violate the staging PK.
    ;WITH ranked AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY invoice_id,invoice_line_no
            ORDER BY change_timestamp DESC) AS rn
        FROM stg.Fact_Sales WHERE batch_id=@batch
    )
    MERGE gold.Fact_Sales WITH (HOLDLOCK) AS t
    USING (
        SELECT r.*,
            COALESCE(d0.date_key,-1) AS date_key,
            COALESCE(d1.vehicle_key,-1) AS vehicle_key,
            COALESCE(d2.dealer_key,-1) AS dealer_key
        FROM ranked r
        LEFT JOIN gold.Dim_Date d0 ON d0.full_date=r.invoice_date
        LEFT JOIN gold.Dim_Vehicle d1 ON d1.vin=r.vin
        LEFT JOIN gold.Dim_Dealer d2 ON d2.dealer_code=r.dealer_code
        WHERE r.rn=1
    ) AS s ON t.invoice_id=s.invoice_id AND t.invoice_line_no=s.invoice_line_no
    WHEN MATCHED AND s.change_timestamp>t.change_timestamp
        AND (t.is_deleted=0 OR s.operation='INSERT')
        THEN UPDATE SET
            is_deleted=CASE WHEN s.operation='DELETE' THEN 1 ELSE 0 END,
            batch_id=s.batch_id,
            change_timestamp=s.change_timestamp,
            operation=s.operation,
            date_key=s.date_key,
            vehicle_key=s.vehicle_key,
            dealer_key=s.dealer_key,
            vin=s.vin,
            dealer_code=s.dealer_code,
            invoice_date=s.invoice_date,
            units_sold=s.units_sold,
            gross_amount=s.gross_amount,
            discount_amount=s.discount_amount,
            net_sales_amount=s.net_sales_amount,
            currency=s.currency
    WHEN NOT MATCHED AND s.operation='INSERT' THEN INSERT (
        is_deleted,batch_id,change_timestamp,operation,date_key,vehicle_key,dealer_key,invoice_id,invoice_line_no,vin,dealer_code,invoice_date,units_sold,gross_amount,discount_amount,net_sales_amount,currency)
        VALUES (0,s.batch_id,s.change_timestamp,s.operation,s.date_key,s.vehicle_key,s.dealer_key,s.invoice_id,s.invoice_line_no,s.vin,s.dealer_code,s.invoice_date,s.units_sold,s.gross_amount,s.discount_amount,s.net_sales_amount,s.currency)
    OUTPUT 'Fact_Sales', CASE WHEN s.operation='DELETE' THEN 'DELETE'
        WHEN deleted.is_deleted=1 THEN 'INSERT' ELSE $action END INTO @actions;

    UPDATE gold.Audit SET active_count=(SELECT COUNT_BIG(*) FROM gold.Fact_Sales WHERE is_deleted=0)
    WHERE run_id=@run AND target='Fact_Sales';
    UPDATE a SET inserted_count=c.ins, updated_count=c.upd, deleted_count=c.del,
        rejected=a.received-c.ins-c.upd-c.del, ended_at=SYSUTCDATETIME(), status='SUCCESS'
    FROM gold.Audit a CROSS APPLY (
        SELECT COUNT(CASE WHEN action_name='INSERT' THEN 1 END) ins,
               COUNT(CASE WHEN action_name='UPDATE' THEN 1 END) upd,
               COUNT(CASE WHEN action_name='DELETE' THEN 1 END) del
        FROM @actions WHERE target=a.target
    ) c WHERE a.run_id=@run AND a.target LIKE 'Fact%';
END;
GO

-- Call inside the same transaction immediately after LoadFacts. A winning
-- image carries this batch and timestamp, including soft deletes.
CREATE OR ALTER PROCEDURE gold.RejectedChanges @batch varchar(4)
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @Production nvarchar(max), @Sales nvarchar(max);
    ;WITH ranked AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY production_order_id,vin
            ORDER BY change_timestamp DESC) AS rn
        FROM stg.Fact_Production WHERE batch_id=@batch
    )
    SELECT @Production=(
        SELECT s.production_order_id,s.vin,s.change_timestamp,s.operation,
            CASE WHEN s.rn>1 THEN 'Superseded within batch'
                 WHEN f.batch_id IS NULL THEN 'No matching fact'
                 WHEN s.change_timestamp<=f.change_timestamp THEN 'Stale or equal timestamp'
                 ELSE 'Fact already deleted' END AS reason
        FROM ranked s LEFT JOIN gold.Fact_Production f
            ON f.production_order_id=s.production_order_id AND f.vin=s.vin
        WHERE f.batch_id IS NULL OR f.batch_id<>@batch OR f.change_timestamp<>s.change_timestamp
        FOR JSON PATH
    );
    ;WITH ranked AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY invoice_id,invoice_line_no
            ORDER BY change_timestamp DESC) AS rn
        FROM stg.Fact_Sales WHERE batch_id=@batch
    )
    SELECT @Sales=(
        SELECT s.invoice_id,s.invoice_line_no,s.change_timestamp,s.operation,
            CASE WHEN s.rn>1 THEN 'Superseded within batch'
                 WHEN f.batch_id IS NULL THEN 'No matching fact'
                 WHEN s.change_timestamp<=f.change_timestamp THEN 'Stale or equal timestamp'
                 ELSE 'Fact already deleted' END AS reason
        FROM ranked s LEFT JOIN gold.Fact_Sales f
            ON f.invoice_id=s.invoice_id AND f.invoice_line_no=s.invoice_line_no
        WHERE f.batch_id IS NULL OR f.batch_id<>@batch OR f.change_timestamp<>s.change_timestamp
        FOR JSON PATH
    );
    SELECT 'Fact_Production' AS target,COALESCE(@Production,N'[]') AS details
    UNION ALL SELECT 'Fact_Sales',COALESCE(@Sales,N'[]');
END;
GO
