IF OBJECT_ID('gold.Reconciliation','U') IS NULL
CREATE TABLE gold.Reconciliation (
    run_id uniqueidentifier NOT NULL, target varchar(40) NOT NULL,
    business_date date NOT NULL, currency varchar(3) NOT NULL,
    silver_count bigint NOT NULL, gold_count bigint NOT NULL,
    silver_net decimal(38,4), gold_net decimal(38,4),
    PRIMARY KEY(run_id,target,business_date,currency),
    FOREIGN KEY(run_id,target) REFERENCES gold.Audit(run_id,target)
);
GO
CREATE OR ALTER PROCEDURE gold.Reconcile @run uniqueidentifier
AS
BEGIN
    SET NOCOUNT ON;
    -- Reconstruct active Silver balances independently of the fact tables.
    ;WITH history AS (
        SELECT *, ROW_NUMBER() OVER(PARTITION BY production_order_id,vin
            ORDER BY change_timestamp DESC,batch_id ASC) AS rn
        FROM stg.Fact_Production
    ), balances AS (
        SELECT completion_date AS dt, '' AS cur, CAST(NULL AS decimal(19,4)) AS amount, 1 AS src
        FROM history WHERE rn=1 AND operation<>'DELETE'
        UNION ALL
        SELECT completion_date, '', CAST(NULL AS decimal(19,4)), 0
        FROM gold.Fact_Production WHERE is_deleted=0
    )
    INSERT gold.Reconciliation
    SELECT @run,'Fact_Production',dt,cur,
        COUNT_BIG(CASE WHEN src=1 THEN 1 END),COUNT_BIG(CASE WHEN src=0 THEN 1 END),
        SUM(CASE WHEN src=1 THEN amount END),SUM(CASE WHEN src=0 THEN amount END)
    FROM balances GROUP BY dt,cur;
    ;WITH history AS (
        SELECT *, ROW_NUMBER() OVER(PARTITION BY invoice_id,invoice_line_no
            ORDER BY change_timestamp DESC,batch_id ASC) AS rn
        FROM stg.Fact_Sales
    ), balances AS (
        SELECT invoice_date AS dt, currency AS cur, net_sales_amount AS amount, 1 AS src
        FROM history WHERE rn=1 AND operation<>'DELETE'
        UNION ALL
        SELECT invoice_date, currency, net_sales_amount, 0
        FROM gold.Fact_Sales WHERE is_deleted=0
    )
    INSERT gold.Reconciliation
    SELECT @run,'Fact_Sales',dt,cur,
        COUNT_BIG(CASE WHEN src=1 THEN 1 END),COUNT_BIG(CASE WHEN src=0 THEN 1 END),
        SUM(CASE WHEN src=1 THEN amount END),SUM(CASE WHEN src=0 THEN amount END)
    FROM balances GROUP BY dt,cur;
END;
GO
CREATE OR ALTER VIEW gold.v_CDC AS
SELECT *,received-inserted_count-updated_count-deleted_count-rejected AS unaccounted
FROM gold.Audit;
GO
CREATE OR ALTER VIEW gold.v_Reconciliation AS
SELECT a.batch_id,r.*,gold_count-silver_count AS row_difference,
    CASE WHEN r.target='Fact_Sales' THEN
        CAST(COALESCE(gold_net,0) AS decimal(37,4))-CAST(COALESCE(silver_net,0) AS decimal(37,4))
    END AS net_difference
FROM gold.Reconciliation r JOIN gold.Audit a ON a.run_id=r.run_id AND a.target=r.target;
GO
