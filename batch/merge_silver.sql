DECLARE version_at TIMESTAMP;
DECLARE batch_start TIMESTAMP DEFAULT (
  SELECT TIMESTAMP_TRUNC(MIN(timestamp_utc), DAY) FROM `${stage_table}`
);
DECLARE batch_end TIMESTAMP DEFAULT (
  SELECT TIMESTAMP_ADD(TIMESTAMP_TRUNC(MAX(timestamp_utc), DAY), INTERVAL 1 DAY)
  FROM `${stage_table}`
);

-- Les rejets restent visibles même quand toutes les observations du lot sont invalides.
MERGE `${reject_table}` AS target
USING (
  SELECT * FROM `${reject_stage}`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY reject_id ORDER BY rule_id) = 1
) AS rejected
ON target.reject_id = rejected.reject_id
WHEN NOT MATCHED THEN INSERT (
  reject_id, run_id, pipeline_name, step, rejected_at, rule_id, reason,
  country_code, field_name, gcs_uri, timestamp_utc, payload
) VALUES (
  rejected.reject_id, @run_id, 'load_history', 'clean_history', CURRENT_TIMESTAMP(),
  rejected.rule_id, rejected.reason, rejected.country_code, rejected.field_name,
  @reject_uri, rejected.timestamp_utc, PARSE_JSON(rejected.payload_text)
);

ASSERT EXISTS (SELECT 1 FROM `${stage_table}`) AS 'Le lot ne contient aucune ligne valide';

BEGIN TRANSACTION;

IF NOT EXISTS (
  SELECT 1 FROM `${runs_table}`
  WHERE run_id = @run_id AND pipeline_name = 'load_history'
    AND step = 'merge_silver' AND status = 'SUCCEEDED'
) THEN
  SET version_at = CURRENT_TIMESTAMP();

  ASSERT NOT EXISTS (
    SELECT 1
    FROM `${stage_table}`
    GROUP BY country_code, timestamp_utc
    HAVING COUNT(*) > 1
  ) AS 'Plusieurs observations entrantes pour la même clé';

  ASSERT NOT EXISTS (
    SELECT 1
    FROM `${silver_table}` AS stored
    JOIN `${stage_table}` AS incoming
      USING (country_code, timestamp_utc)
    WHERE stored.is_current
      AND stored.timestamp_utc >= batch_start AND stored.timestamp_utc < batch_end
    GROUP BY stored.country_code, stored.timestamp_utc
    HAVING COUNT(*) > 1 OR COUNTIF(stored.source != 'BATCH') > 0
  ) AS 'Clé Silver en conflit avec une autre version courante ou une autre source';

  CREATE TEMP TABLE delta AS
  SELECT incoming.*
  FROM `${stage_table}` AS incoming
  LEFT JOIN `${silver_table}` AS stored
    ON stored.country_code = incoming.country_code
    AND stored.timestamp_utc = incoming.timestamp_utc
    AND stored.is_current
    AND stored.timestamp_utc >= batch_start AND stored.timestamp_utc < batch_end
  WHERE stored.valid_from IS NULL
    OR TO_JSON_STRING((SELECT AS STRUCT
      stored.timestamp_utc,
      stored.country_code,
      stored.generation_mw,
      stored.pumping_consumption_mw,
      stored.total_load_mw,
      stored.electricity_price_eur_mwh,
      stored.total_load_forecast_mw,
      stored.electricity_price_day_ahead_eur_mwh,
      stored.temperature_5_city_mean_c,
      stored.temperature_min_5_city_mean_c,
      stored.temperature_max_5_city_mean_c,
      stored.pressure_5_city_mean_hpa,
      stored.humidity_5_city_mean_pct,
      stored.wind_speed_5_city_mean_m_s,
      stored.rain_1h_5_city_mean_mm,
      stored.rain_3h_5_city_mean_mm,
      stored.snow_3h_5_city_mean_mm,
      stored.cloud_cover_5_city_mean_pct,
      stored.wind_direction_5_city_mean_deg,
      stored.weather_id_mode,
      stored.weather_main_mode,
      stored.weather_description_mode,
      stored.weather_icon_mode
    )) IS DISTINCT FROM TO_JSON_STRING(incoming);

  MERGE `${silver_table}` AS stored
  USING delta
  ON stored.country_code = delta.country_code
    AND stored.timestamp_utc = delta.timestamp_utc
    AND stored.is_current
    AND stored.timestamp_utc >= batch_start AND stored.timestamp_utc < batch_end
  WHEN MATCHED THEN UPDATE SET valid_to = version_at, is_current = FALSE;

  INSERT INTO `${silver_table}` (
    timestamp_utc,
    country_code,
    generation_mw,
    pumping_consumption_mw,
    total_load_mw,
    electricity_price_eur_mwh,
    total_load_forecast_mw,
    electricity_price_day_ahead_eur_mwh,
    temperature_5_city_mean_c,
    temperature_min_5_city_mean_c,
    temperature_max_5_city_mean_c,
    pressure_5_city_mean_hpa,
    humidity_5_city_mean_pct,
    wind_speed_5_city_mean_m_s,
    rain_1h_5_city_mean_mm,
    rain_3h_5_city_mean_mm,
    snow_3h_5_city_mean_mm,
    cloud_cover_5_city_mean_pct,
    wind_direction_5_city_mean_deg,
    weather_id_mode,
    weather_main_mode,
    weather_description_mode,
    weather_icon_mode,
    event_id, source, valid_from, valid_to, is_current
  )
  SELECT
    timestamp_utc,
    country_code,
    generation_mw,
    pumping_consumption_mw,
    total_load_mw,
    electricity_price_eur_mwh,
    total_load_forecast_mw,
    electricity_price_day_ahead_eur_mwh,
    temperature_5_city_mean_c,
    temperature_min_5_city_mean_c,
    temperature_max_5_city_mean_c,
    pressure_5_city_mean_hpa,
    humidity_5_city_mean_pct,
    wind_speed_5_city_mean_m_s,
    rain_1h_5_city_mean_mm,
    rain_3h_5_city_mean_mm,
    snow_3h_5_city_mean_mm,
    cloud_cover_5_city_mean_pct,
    wind_direction_5_city_mean_deg,
    weather_id_mode,
    weather_main_mode,
    weather_description_mode,
    weather_icon_mode,
    NULL, 'BATCH', version_at, NULL, TRUE
  FROM delta;

  INSERT INTO `${runs_table}` (
    run_id, pipeline_name, step, status, started_at, finished_at, snapshot_at, window_start, window_end,
    rows_read, rows_written, rows_rejected, duplicate_rows, gcs_uri, metrics
  )
  SELECT @run_id, 'load_history', 'merge_silver', 'SUCCEEDED', @started_at,
    version_at, version_at, batch_start, batch_end, @rows_read, COUNT(*), @rows_rejected, @duplicate_rows,
    @input_uri, PARSE_JSON(@metrics)
  FROM delta;
END IF;

COMMIT TRANSACTION;
