-- M05 Feedback SLA (docs/METRICS.md): a row per completed interview and interviewer, the feedback
-- expected (fct_interview's grain, ADR-0015). Missing feedback counts against both SLAs, so the
-- shares are within / rows, and the median latency is over the feedback that came.
DROP VIEW IF EXISTS metrics.m05_feedback_sla;
CREATE VIEW metrics.m05_feedback_sla AS
SELECT
    i.interview_id,
    i.interviewer_employee_id,
    d.week_start_date AS week,
    d.month_start_date AS month,
    e.org,
    i.is_overloaded,
    i.feedback_latency_hours,
    coalesce(i.feedback_within_24h, FALSE) AS within_24h,
    coalesce(i.feedback_within_48h, FALSE) AS within_48h
FROM gold.fct_interview AS i
JOIN gold.dim_date AS d ON d.date_key = i.scheduled_date_key
JOIN gold.dim_employee AS e ON e.employee_sk = i.interviewer_employee_sk
WHERE i.final_status = 'completed';
