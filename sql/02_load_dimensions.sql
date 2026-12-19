CREATE OR ALTER PROCEDURE gold.Backfill
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE f SET date_key=d.date_key
    FROM gold.Fact_Production f JOIN gold.Dim_Date d ON f.completion_date=d.full_date
    WHERE f.date_key=-1 AND d.date_key<>-1;
    UPDATE f SET vehicle_key=d.vehicle_key
    FROM gold.Fact_Production f JOIN gold.Dim_Vehicle d ON f.vin=d.vin
    WHERE f.vehicle_key=-1 AND d.vehicle_key<>-1;
    UPDATE f SET plant_key=d.plant_key
    FROM gold.Fact_Production f JOIN gold.Dim_Plant d ON f.plant_code=d.plant_code
    WHERE f.plant_key=-1 AND d.plant_key<>-1;
    UPDATE f SET defect_key=d.defect_key
    FROM gold.Fact_Production f JOIN gold.Dim_Defect d ON f.primary_defect_code=d.defect_code
    WHERE f.defect_key=-1 AND d.defect_key<>-1 AND f.inspection_available=1;
    UPDATE f SET date_key=d.date_key
    FROM gold.Fact_Sales f JOIN gold.Dim_Date d ON f.invoice_date=d.full_date
    WHERE f.date_key=-1 AND d.date_key<>-1;
    UPDATE f SET vehicle_key=d.vehicle_key
    FROM gold.Fact_Sales f JOIN gold.Dim_Vehicle d ON f.vin=d.vin
    WHERE f.vehicle_key=-1 AND d.vehicle_key<>-1;
    UPDATE f SET dealer_key=d.dealer_key
    FROM gold.Fact_Sales f JOIN gold.Dim_Dealer d ON f.dealer_code=d.dealer_code
    WHERE f.dealer_key=-1 AND d.dealer_key<>-1;
END;
GO
CREATE OR ALTER PROCEDURE gold.LoadDimensions @batch varchar(4), @run uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    DECLARE @actions TABLE(target varchar(40), action_name varchar(10));

    IF EXISTS (SELECT 1 FROM stg.Dim_Date WHERE batch_id=@batch AND (date_key<>CONVERT(int,CONVERT(char(8),full_date,112)) OR full_date='00010101'))
        THROW 51001, 'Invalid or reserved Date member', 1;
    MERGE gold.Dim_Date AS t
    USING (SELECT * FROM stg.Dim_Date WHERE batch_id=@batch) AS s
    ON t.full_date=s.full_date
    WHEN MATCHED THEN UPDATE SET
        [day]=s.[day], [month]=s.[month], [quarter]=s.[quarter], [year]=s.[year], [week]=s.[week], [day_name]=s.[day_name]
    WHEN NOT MATCHED THEN INSERT ([date_key],[full_date],[day],[month],[quarter],[year],[week],[day_name])
        VALUES (s.[date_key],s.[full_date],s.[day],s.[month],s.[quarter],s.[year],s.[week],s.[day_name])
    OUTPUT 'Dim_Date', $action INTO @actions;
    UPDATE gold.Audit SET active_count=(SELECT COUNT_BIG(*) FROM gold.Dim_Date WHERE date_key<>-1)
    WHERE run_id=@run AND target='Dim_Date';

    IF EXISTS (SELECT 1 FROM stg.Dim_Vehicle WHERE batch_id=@batch AND vin='UNKNOWN')
        THROW 51001, 'Invalid or reserved Vehicle member', 1;
    MERGE gold.Dim_Vehicle AS t
    USING (SELECT * FROM stg.Dim_Vehicle WHERE batch_id=@batch) AS s
    ON t.vin=s.vin
    WHEN MATCHED THEN UPDATE SET
        [model_code]=s.[model_code], [model_name]=s.[model_name], [variant]=s.[variant], [engine_type]=s.[engine_type], [fuel_type]=s.[fuel_type], [model_year]=s.[model_year]
    WHEN NOT MATCHED THEN INSERT ([vin],[model_code],[model_name],[variant],[engine_type],[fuel_type],[model_year])
        VALUES (s.[vin],s.[model_code],s.[model_name],s.[variant],s.[engine_type],s.[fuel_type],s.[model_year])
    OUTPUT 'Dim_Vehicle', $action INTO @actions;
    UPDATE gold.Audit SET active_count=(SELECT COUNT_BIG(*) FROM gold.Dim_Vehicle WHERE vehicle_key<>-1)
    WHERE run_id=@run AND target='Dim_Vehicle';

    IF EXISTS (SELECT 1 FROM stg.Dim_Plant WHERE batch_id=@batch AND plant_code='UNKNOWN')
        THROW 51001, 'Invalid or reserved Plant member', 1;
    MERGE gold.Dim_Plant AS t
    USING (SELECT * FROM stg.Dim_Plant WHERE batch_id=@batch) AS s
    ON t.plant_code=s.plant_code
    WHEN MATCHED THEN UPDATE SET
        [plant_name]=s.[plant_name], [city]=s.[city], [state]=s.[state], [country]=s.[country], [daily_capacity_units]=s.[daily_capacity_units]
    WHEN NOT MATCHED THEN INSERT ([plant_code],[plant_name],[city],[state],[country],[daily_capacity_units])
        VALUES (s.[plant_code],s.[plant_name],s.[city],s.[state],s.[country],s.[daily_capacity_units])
    OUTPUT 'Dim_Plant', $action INTO @actions;
    UPDATE gold.Audit SET active_count=(SELECT COUNT_BIG(*) FROM gold.Dim_Plant WHERE plant_key<>-1)
    WHERE run_id=@run AND target='Dim_Plant';

    IF EXISTS (SELECT 1 FROM stg.Dim_Dealer WHERE batch_id=@batch AND dealer_code='UNKNOWN')
        THROW 51001, 'Invalid or reserved Dealer member', 1;
    MERGE gold.Dim_Dealer AS t
    USING (SELECT * FROM stg.Dim_Dealer WHERE batch_id=@batch) AS s
    ON t.dealer_code=s.dealer_code
    WHEN MATCHED THEN UPDATE SET
        [dealer_name]=s.[dealer_name], [region]=s.[region], [city]=s.[city], [state]=s.[state]
    WHEN NOT MATCHED THEN INSERT ([dealer_code],[dealer_name],[region],[city],[state])
        VALUES (s.[dealer_code],s.[dealer_name],s.[region],s.[city],s.[state])
    OUTPUT 'Dim_Dealer', $action INTO @actions;
    UPDATE gold.Audit SET active_count=(SELECT COUNT_BIG(*) FROM gold.Dim_Dealer WHERE dealer_key<>-1)
    WHERE run_id=@run AND target='Dim_Dealer';

    IF EXISTS (SELECT 1 FROM stg.Dim_Defect WHERE batch_id=@batch AND defect_code='UNKNOWN')
        THROW 51001, 'Invalid or reserved Defect member', 1;
    MERGE gold.Dim_Defect AS t
    USING (SELECT * FROM stg.Dim_Defect WHERE batch_id=@batch) AS s
    ON t.defect_code=s.defect_code
    WHEN MATCHED THEN UPDATE SET
        [defect_category]=s.[defect_category], [severity]=s.[severity], [defect_description]=s.[defect_description]
    WHEN NOT MATCHED THEN INSERT ([defect_code],[defect_category],[severity],[defect_description])
        VALUES (s.[defect_code],s.[defect_category],s.[severity],s.[defect_description])
    OUTPUT 'Dim_Defect', $action INTO @actions;
    UPDATE gold.Audit SET active_count=(SELECT COUNT_BIG(*) FROM gold.Dim_Defect WHERE defect_key<>-1)
    WHERE run_id=@run AND target='Dim_Defect';

    EXEC gold.Backfill;
    UPDATE a SET inserted_count=c.ins, updated_count=c.upd, deleted_count=c.del,
        rejected=a.received-c.ins-c.upd-c.del, ended_at=SYSUTCDATETIME(), status='SUCCESS'
    FROM gold.Audit a CROSS APPLY (
        SELECT COUNT(CASE WHEN action_name='INSERT' THEN 1 END) ins,
               COUNT(CASE WHEN action_name='UPDATE' THEN 1 END) upd,
               COUNT(CASE WHEN action_name='DELETE' THEN 1 END) del
        FROM @actions WHERE target=a.target
    ) c WHERE a.run_id=@run AND a.target LIKE 'Dim%';
END;
GO
