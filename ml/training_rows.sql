SELECT
  timestamp_utc,
  country_code,
  ${numeric_fields}
FROM `${silver_table}`
WHERE source = 'BATCH'
  AND timestamp_utc >= @train_start
  AND timestamp_utc < @validation_end
  AND valid_from <= @snapshot_at
  AND (valid_to IS NULL OR valid_to > @snapshot_at)
  AND `${target}` IS NOT NULL
  AND `${baseline}` IS NOT NULL
ORDER BY timestamp_utc, country_code;
