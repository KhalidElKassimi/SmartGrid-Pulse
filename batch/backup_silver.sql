DECLARE committed STRUCT<version_at TIMESTAMP, batch_start TIMESTAMP, batch_end TIMESTAMP> DEFAULT (
  SELECT AS STRUCT snapshot_at AS version_at, window_start AS batch_start, window_end AS batch_end
  FROM `${runs_table}`
  WHERE run_id = @run_id AND pipeline_name = 'load_history'
    AND step = 'merge_silver' AND status = 'SUCCEEDED'
  ORDER BY finished_at DESC
  LIMIT 1
);

ASSERT committed.version_at IS NOT NULL AS 'L’écriture Silver doit être confirmée';

CREATE TEMP TABLE changed_days AS
SELECT DISTINCT DATE(silver.timestamp_utc) AS measure_date
FROM `${silver_table}` AS silver
JOIN `${stage_table}` AS accepted USING (country_code, timestamp_utc)
WHERE silver.source = 'BATCH' AND silver.valid_from = committed.version_at
  AND silver.timestamp_utc >= committed.batch_start AND silver.timestamp_utc < committed.batch_end;

FOR item IN (
  SELECT measure_date FROM changed_days ORDER BY measure_date
) DO
  EXECUTE IMMEDIATE FORMAT("""
    EXPORT DATA OPTIONS (uri=%T, format='PARQUET', overwrite=TRUE) AS
    SELECT silver.* REPLACE (
      IF(silver.valid_from = @version_at, CAST(NULL AS TIMESTAMP), silver.valid_to) AS valid_to,
      silver.valid_from = @version_at AS is_current
    )
    FROM `${silver_table}` AS silver
    JOIN `${stage_table}` AS accepted USING (country_code, timestamp_utc)
    WHERE silver.timestamp_utc >= TIMESTAMP(@measure_date)
      AND silver.timestamp_utc < TIMESTAMP(DATE_ADD(@measure_date, INTERVAL 1 DAY))
      AND silver.source = 'BATCH'
      AND (silver.valid_from = @version_at OR silver.valid_to = @version_at)
  """, CONCAT(@backup_root, '/date=', CAST(item.measure_date AS STRING), '/part-*.parquet'))
  USING item.measure_date AS measure_date, committed.version_at AS version_at;
END FOR;

SELECT COUNT(*) AS rows_exported
FROM `${silver_table}` AS silver
JOIN `${stage_table}` AS accepted USING (country_code, timestamp_utc)
WHERE silver.source = 'BATCH'
  AND silver.timestamp_utc >= committed.batch_start AND silver.timestamp_utc < committed.batch_end
  AND (silver.valid_from = committed.version_at OR silver.valid_to = committed.version_at);
