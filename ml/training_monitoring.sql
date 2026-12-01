MERGE `${runs_table}` AS stored
USING (SELECT @run_id AS run_id, @step AS step) AS incoming
ON stored.pipeline_name = 'train_model' AND stored.run_id = incoming.run_id AND stored.step = incoming.step
WHEN MATCHED THEN UPDATE SET
  status = @status, started_at = @started_at, finished_at = @finished_at, duration_ms = @duration_ms,
  snapshot_at = @snapshot_at, window_start = @window_start, window_end = @window_end, rows_read = @rows_read,
  gcs_uri = @gcs_uri, model_version = @model_version, error_message = @error, metrics = PARSE_JSON(@metrics)
WHEN NOT MATCHED THEN INSERT (
  run_id, pipeline_name, step, status, started_at, finished_at, duration_ms, snapshot_at, window_start,
  window_end, rows_read, gcs_uri, model_version, error_message, metrics
) VALUES (
  @run_id, 'train_model', @step, @status, @started_at, @finished_at, @duration_ms, @snapshot_at, @window_start,
  @window_end, @rows_read, @gcs_uri, @model_version, @error, PARSE_JSON(@metrics)
);
