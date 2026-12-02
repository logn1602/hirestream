-- M03 Stage conversion (docs/METRICS.md): per cohort of applications (their applied week) and
-- cut, how many reached each stage. Conversion S -> S+1 is reached S+1 / reached S, from the
-- counts, so any cut sums. A cohort is mature once its last day is 60 days old as of the data's
-- newest event: only mature cohorts are judged (right-censoring).
DROP VIEW IF EXISTS metrics.m03_stage_conversion;
CREATE VIEW metrics.m03_stage_conversion AS
WITH as_of AS (SELECT CAST(max(last_event_ts) AS DATE) AS d FROM gold.fct_application_pipeline)
SELECT
    d.week_start_date AS cohort_week,
    c.channel,
    p.is_internal,
    r.org,
    count(*) AS applied,
    count(p.recruiter_screen_date_key) AS recruiter_screen,
    count(p.phone_screen_date_key) AS phone_screen,
    count(p.onsite_date_key) AS onsite,
    count(p.offer_date_key) AS offer,
    sum(CASE WHEN p.outcome = 'hired' THEN 1 ELSE 0 END) AS hired,
    d.week_start_date + 6 + 60 <= max(a.d) AS is_mature
FROM gold.fct_application_pipeline AS p
JOIN gold.dim_date AS d ON d.date_key = p.applied_date_key
JOIN gold.dim_source_channel AS c ON c.channel_key = p.channel_key
JOIN gold.dim_requisition AS r ON r.requisition_sk = p.requisition_sk
CROSS JOIN as_of AS a
GROUP BY d.week_start_date, c.channel, p.is_internal, r.org;
