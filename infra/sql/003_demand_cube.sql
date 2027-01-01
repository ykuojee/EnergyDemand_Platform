-- Explicit OLAP grouping sets; London dimensions are populated by the loader.
-- Do not add totals from different levels: each level summarizes the same facts.
BEGIN;

CREATE OR REPLACE VIEW vw_demand_cube AS
SELECT CASE GROUPING(d.year, d.month, d.date, d.weekday, t.hour)
         WHEN 31 THEN 'total'
         WHEN 15 THEN 'year'
         WHEN 7 THEN 'year_month'
         WHEN 3 THEN 'year_month_day'
         WHEN 2 THEN 'year_month_day_hour'
         WHEN 6 THEN 'year_month_hour'
         WHEN 14 THEN 'year_hour'
         WHEN 30 THEN 'hour'
         WHEN 23 THEN 'month'
         WHEN 22 THEN 'month_hour'
         WHEN 29 THEN 'weekday'
         WHEN 28 THEN 'weekday_hour'
         WHEN 4 THEN 'year_month_weekday_hour'
       END AS cube_level,
       d.year, d.month, d.date AS local_date, d.weekday, t.hour AS local_hour,
       count(*) AS observed_slots,
       sum(f.demand_mw) AS sum_demand_mw,
       avg(f.demand_mw) AS mean_mw,
       min(f.demand_mw) AS min_mw,
       max(f.demand_mw) AS max_mw,
       sum(f.demand_mw) * 0.5 AS observed_energy_mwh
FROM fact_demand f
JOIN dim_date d USING (date_key)
JOIN dim_time t USING (time_key)
WHERE f.dataset_id = 'ATL'
GROUP BY GROUPING SETS (
    (), (d.year), (d.year, d.month), (d.year, d.month, d.date),
    (d.year, d.month, d.date, t.hour), (d.year, d.month, t.hour),
    (d.year, t.hour), (t.hour), (d.month), (d.month, t.hour),
    (d.weekday), (d.weekday, t.hour), (d.year, d.month, d.weekday, t.hour)
);

INSERT INTO schema_migrations(version) VALUES ('003_demand_cube') ON CONFLICT DO NOTHING;
COMMIT;
