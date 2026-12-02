-- M06 Interview disruption (docs/METRICS.md): per ISO week and interview type, the interviews
-- (each once, not per interviewer) and how many were rescheduled, cancelled, or a no-show by
-- either side. Rates are each count / interviews.
DROP VIEW IF EXISTS metrics.m06_interview_disruption;
CREATE VIEW metrics.m06_interview_disruption AS
WITH interviews AS (
    SELECT DISTINCT interview_id, interview_type, scheduled_date_key, reschedule_count, final_status
    FROM gold.fct_interview
)
SELECT
    d.week_start_date AS week,
    d.month_start_date AS month,
    x.interview_type,
    count(*) AS interviews,
    sum(CASE WHEN x.reschedule_count > 0 THEN 1 ELSE 0 END) AS rescheduled,
    sum(CASE WHEN x.final_status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled,
    sum(CASE WHEN x.final_status = 'no_show_candidate' THEN 1 ELSE 0 END) AS candidate_no_shows,
    sum(CASE WHEN x.final_status = 'no_show_interviewer' THEN 1 ELSE 0 END) AS interviewer_no_shows
FROM interviews AS x
JOIN gold.dim_date AS d ON d.date_key = x.scheduled_date_key
GROUP BY d.week_start_date, d.month_start_date, x.interview_type;
