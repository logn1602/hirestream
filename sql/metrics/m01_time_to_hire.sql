-- M01 Time to hire (docs/METRICS.md): a row per hired application, the days from applying to
-- accepting its offer, dated by the decision. p50 and p90 for any cut come from these rows.
DROP VIEW IF EXISTS metrics.m01_time_to_hire;
CREATE VIEW metrics.m01_time_to_hire AS
SELECT
    p.application_id,
    d.date AS decided_on,
    d.week_start_date AS decision_week,
    d.month_start_date AS decision_month,
    r.org,
    r.role_family,
    r.job_level,
    c.channel,
    p.is_internal,
    p.days_applied_to_accept AS days_to_hire
FROM gold.fct_application_pipeline AS p
JOIN gold.dim_date AS d ON d.date_key = p.offer_decision_date_key
JOIN gold.dim_requisition AS r ON r.requisition_sk = p.requisition_sk
JOIN gold.dim_source_channel AS c ON c.channel_key = p.channel_key
WHERE p.outcome = 'hired';
