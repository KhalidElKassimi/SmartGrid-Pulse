SELECT MAX(merged.snapshot_at) AS snapshot_at
FROM `${runs_table}` AS merged
WHERE merged.pipeline_name = 'load_history'
  AND merged.step = 'merge_silver'
  AND merged.status = 'SUCCEEDED'
  AND merged.rows_written > 0
  AND EXISTS (
    SELECT 1
    FROM `${runs_table}` AS saved
    WHERE saved.run_id = merged.run_id
      AND saved.pipeline_name = 'load_history'
      AND saved.step = 'backup_silver'
      AND saved.status = 'SUCCEEDED'
  );
