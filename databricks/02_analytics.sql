-- Set your catalog and schema in the SQL editor before executing.
-- Carrier scorecard (exclude small groups from comparisons).
SELECT carrier, flights, eligible_arrivals, ROUND(on_time_pct,2) AS on_time_pct,
       avg_arrival_delay, punctuality_rank
FROM gold_carriers WHERE eligible_arrivals >= 30 ORDER BY punctuality_rank;
-- Route risk by carrier; window function preserves each route's grain.
WITH rates AS (
 SELECT carrier, route, eligible_arrivals, 100.0 * TRY_DIVIDE(late_arrivals, eligible_arrivals) AS delay_pct
 FROM gold_routes WHERE eligible_arrivals >= 30
), ranked AS (
 SELECT *, DENSE_RANK() OVER(PARTITION BY carrier ORDER BY delay_pct DESC) AS risk_rank FROM rates
) SELECT * FROM ranked WHERE risk_rank <= 5;
-- Explicit fact-to-dimension join.
SELECT d.month, c.carrier, COUNT(*) AS flights, SUM(CASE WHEN f.late THEN 1 ELSE 0 END) AS late_arrivals
FROM gold_fact_flights f JOIN gold_dim_date d ON d.flight_date=f.flight_date
JOIN gold_dim_carrier c ON c.carrier=f.carrier GROUP BY d.month,c.carrier ORDER BY d.month,c.carrier;
SELECT * FROM gold_reconciliation;
SELECT * FROM gold_quality;
SELECT * FROM gold_audit;
SELECT * FROM gold_model_evaluation;
