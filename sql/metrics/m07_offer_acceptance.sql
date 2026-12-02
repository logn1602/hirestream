-- M07 Offer acceptance (docs/METRICS.md): per decision week, internal or not, and days-to-offer
-- bucket (HT4: whole days from the applied date to the offer date, as the generator counts them),
-- the offers accepted and declined. A no-start's offer was accepted; rescinded and pending offers
-- aren't decisions (ADR-0015). Acceptance is accepted / (accepted + declined).
DROP VIEW IF EXISTS metrics.m07_offer_acceptance;
CREATE VIEW metrics.m07_offer_acceptance AS
SELECT
    d.week_start_date AS decision_week,
    d.month_start_date AS decision_month,
    p.is_internal,
    CASE
        WHEN o.date - a.date <= 30 THEN '<=30'
        WHEN o.date - a.date <= 45 THEN '31-45'
        WHEN o.date - a.date <= 60 THEN '46-60'
        ELSE '>60'
    END AS days_to_offer,
    sum(CASE WHEN p.outcome IN ('hired', 'no_start') THEN 1 ELSE 0 END) AS accepted,
    sum(CASE WHEN p.outcome = 'offer_declined' THEN 1 ELSE 0 END) AS declined
FROM gold.fct_application_pipeline AS p
JOIN gold.dim_date AS d ON d.date_key = p.offer_decision_date_key
JOIN gold.dim_date AS a ON a.date_key = p.applied_date_key
JOIN gold.dim_date AS o ON o.date_key = p.offer_date_key
WHERE p.outcome IN ('hired', 'no_start', 'offer_declined')
GROUP BY 1, 2, 3, 4;
