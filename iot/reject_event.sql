MERGE `${reject_table}` AS stored
USING (SELECT @reject_id AS reject_id) AS incoming
ON stored.reject_id = incoming.reject_id
WHEN NOT MATCHED THEN INSERT (
  reject_id, run_id, pipeline_name, step, rejected_at, rule_id, reason, event_id,
  country_code, field_name, gcs_uri, timestamp_utc, payload
) VALUES (
  @reject_id, @run_id, 'iot_process', 'quality', CURRENT_TIMESTAMP(), @rule_id, @reason, @event_id,
  @country_code, @field_name, @uri, @timestamp_utc, PARSE_JSON(@payload, wide_number_mode => 'round')
);
