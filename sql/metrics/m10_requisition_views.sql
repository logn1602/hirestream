-- M10's top requisitions (docs/METRICS.md): per week and requisition, its views, apply starts and
-- apply submits with bots left out, and the bot views left out, from the daily view
-- (agg_jobboard_req_daily, ADR-0029). The top 50 of a period are its largest sum(views).
DROP VIEW IF EXISTS metrics.m10_requisition_views;
CREATE VIEW metrics.m10_requisition_views AS
SELECT
    d.week_start_date AS week,
    d.month_start_date AS month,
    r.req_id,
    r.title,
    r.org,
    sum(a.views) AS views,
    sum(a.apply_starts) AS apply_starts,
    sum(a.apply_submits) AS apply_submits,
    sum(a.bot_views_excluded) AS bot_views_excluded
FROM gold.agg_jobboard_req_daily AS a
JOIN gold.dim_date AS d ON d.date_key = a.event_date_key
JOIN gold.dim_requisition AS r ON r.requisition_sk = a.requisition_sk
GROUP BY d.week_start_date, d.month_start_date, r.req_id, r.title, r.org;
