CREATE OR ALTER VIEW gold.v_ProductionKPI AS
WITH totals AS (
    SELECT f.completion_date, f.plant_code, p.plant_name, v.model_code, v.model_name,
        SUM(CONVERT(bigint,units_produced)) AS production_volume,
        SUM(CASE WHEN units_produced>0 THEN actual_hours END) AS hours_worked,
        SUM(CASE WHEN units_produced>0 THEN CONVERT(bigint,units_produced) END) AS completed_units,
        COUNT_BIG(CASE WHEN units_produced>0 THEN 1 END) AS completed_orders,
        COUNT_BIG(CASE WHEN inspection_available=1 AND units_produced>0 THEN 1 END) AS inspected_orders,
        SUM(CASE WHEN inspection_available=1 AND units_produced>0 THEN CONVERT(bigint,units_produced) END) AS inspected_units,
        SUM(CASE WHEN inspection_available=1 AND units_produced>0 THEN CONVERT(bigint,first_pass_flag) END) AS passed,
        SUM(CASE WHEN inspection_available=1 AND units_produced>0 THEN CONVERT(bigint,defect_count) END) AS defects,
        SUM(CASE WHEN inspection_available=1 AND units_produced>0 THEN rework_hours END) AS rework
    FROM gold.Fact_Production f
    JOIN gold.Dim_Vehicle v ON v.vehicle_key=f.vehicle_key
    JOIN gold.Dim_Plant p ON p.plant_key=f.plant_key
    WHERE f.is_deleted=0
    GROUP BY f.completion_date,f.plant_code,p.plant_name,v.model_code,v.model_name
)
SELECT *, hours_worked/NULLIF(completed_units,0) AS average_manufacturing_hours,
    100.0*inspected_orders/NULLIF(completed_orders,0) AS inspection_coverage_pct,
    100.0*passed/NULLIF(inspected_orders,0) AS first_pass_yield_pct,
    -- Recorded measures per produced unit, plus inspected-only rates.
    100.0*defects/NULLIF(completed_units,0) AS defects_per_100_vehicles,
    rework/NULLIF(completed_units,0) AS rework_hours_per_vehicle,
    100.0*defects/NULLIF(inspected_units,0) AS defects_per_100_inspected,
    rework/NULLIF(inspected_units,0) AS rework_hours_per_inspected
FROM totals;
GO

CREATE OR ALTER VIEW gold.v_SalesKPI AS
SELECT DATEFROMPARTS(YEAR(invoice_date),MONTH(invoice_date),1) AS sales_month,
    f.dealer_code,d.dealer_name,d.region,v.model_code,v.model_name,f.currency,
    SUM(CONVERT(bigint,units_sold)) AS vehicles_sold,
    SUM(net_sales_amount) AS net_revenue,
    SUM(CASE WHEN units_sold>0 THEN net_sales_amount END) /
        NULLIF(SUM(CASE WHEN units_sold>0 THEN CONVERT(bigint,units_sold) END),0) AS average_selling_price,
    100.0*SUM(discount_amount)/NULLIF(SUM(gross_amount),0) AS discount_rate_pct
FROM gold.Fact_Sales f
JOIN gold.Dim_Dealer d ON d.dealer_key=f.dealer_key
JOIN gold.Dim_Vehicle v ON v.vehicle_key=f.vehicle_key
WHERE f.is_deleted=0
GROUP BY DATEFROMPARTS(YEAR(invoice_date),MONTH(invoice_date),1),
    f.dealer_code,d.dealer_name,d.region,v.model_code,v.model_name,f.currency;
GO

CREATE OR ALTER VIEW gold.v_LeadTime AS
WITH sales AS (
    SELECT vin,invoice_date,invoice_id,invoice_line_no,units_sold,
        SUM(CONVERT(bigint,units_sold)) OVER(PARTITION BY vin) AS net_units,
        ROW_NUMBER() OVER(PARTITION BY vin ORDER BY invoice_date DESC,change_timestamp DESC,
            invoice_id DESC,invoice_line_no DESC) AS rn
    FROM gold.Fact_Sales WHERE is_deleted=0
)
SELECT s.vin,s.invoice_id,s.invoice_line_no,p.completion_date,s.invoice_date,
    DATEDIFF(day,p.completion_date,s.invoice_date) AS lead_days
FROM sales s CROSS APPLY (
    SELECT MAX(completion_date) AS completion_date FROM gold.Fact_Production
    WHERE vin=s.vin AND is_deleted=0 AND units_produced>0 AND completion_date<=s.invoice_date
) p
WHERE s.net_units>0 AND s.units_sold>0 AND s.rn=1 AND p.completion_date IS NOT NULL;
GO
