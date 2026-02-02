INSERT INTO `PROJECT_ID.audit_de.gold_events`
(event_date, event_type, total_events, total_amount)
SELECT
  DATE(event_ts) AS event_date,
  event_type,
  COUNT(*) AS total_events,
  SUM(amount) AS total_amount
FROM `PROJECT_ID.audit_de.silver_events`
WHERE DATE(event_ts) > (
  SELECT IFNULL(MAX(event_date), DATE('1970-01-01'))
  FROM `PROJECT_ID.audit_de.gold_events`
)
GROUP BY event_date, event_type;
