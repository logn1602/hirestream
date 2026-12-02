-- M10 Job board funnel (docs/METRICS.md): per week, internal or not, and device (v2 events name
-- one), the events, the suspected bots' events, and the funnel with bots left out: job views,
-- apply starts, apply submits. The bot share is bot_events / events.
DROP VIEW IF EXISTS metrics.m10_jobboard_funnel;
CREATE VIEW metrics.m10_jobboard_funnel AS
SELECT
    d.week_start_date AS week,
    d.month_start_date AS month,
    f.is_internal,
    f.device_type,
    count(*) AS events,
    sum(CASE WHEN f.is_suspected_bot THEN 1 ELSE 0 END) AS bot_events,
    sum(CASE WHEN NOT f.is_suspected_bot AND f.event_type = 'job_view' THEN 1 ELSE 0 END) AS views,
    sum(CASE WHEN NOT f.is_suspected_bot AND f.event_type = 'apply_start' THEN 1 ELSE 0 END)
        AS apply_starts,
    sum(CASE WHEN NOT f.is_suspected_bot AND f.event_type = 'apply_submit' THEN 1 ELSE 0 END)
        AS apply_submits
FROM gold.fct_jobboard_event AS f
JOIN gold.dim_date AS d ON d.date_key = f.event_date_key
GROUP BY d.week_start_date, d.month_start_date, f.is_internal, f.device_type;
