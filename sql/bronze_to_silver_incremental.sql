INSERT INTO `PROJECT_ID.audit_de.silver_events`
SELECT
  event_id,
  event_ts,
  user_id,
  event_type,
  amount,
  ingestion_ts
FROM `PROJECT_ID.audit_de.bronze_events`
WHERE ingestion_ts > (
  SELECT IFNULL(MAX(ingestion_ts), TIMESTAMP('1970-01-01'))
  FROM `PROJECT_ID.audit_de.silver_events`
);
