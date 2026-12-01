DECLARE slice_start TIMESTAMP;
DECLARE slice_end TIMESTAMP;
DECLARE backup_count INT64 DEFAULT 0;
DECLARE rows_read INT64 DEFAULT 0;
DECLARE rows_written INT64 DEFAULT 0;

-- NUMERIC conserve au plus neuf décimales. L'identifiant garde la précision et le signe.
CREATE TEMP FUNCTION weather_key(value NUMERIC) AS (
  COALESCE(CAST(value * NUMERIC '1000000000' AS INT64), CAST('-9223372036854775808' AS INT64))
);
CREATE TEMP FUNCTION precipitation_key(value NUMERIC, slot INT64) AS (
  IF(value IS NULL, -slot, weather_key(value) * 10 + slot)
);

-- Les reçus appartiennent à la même transaction que les écritures Gold.
CREATE TEMP TABLE pending AS
WITH journal AS (
  SELECT
    run_id, pipeline_name, step, status, started_at, finished_at, snapshot_at, window_start,
    window_end, rows_written, event_id, gcs_uri, model_version
  FROM `${runs_table}`
  WHERE (pipeline_name IN ('load_history', 'iot_process') AND step IN ('backup_silver', 'merge_silver'))
    OR (pipeline_name = 'publish_gold' AND step = 'publish_backup')
),
merged AS (
  SELECT run_id, snapshot_at, window_start, window_end, rows_written
  FROM journal
  WHERE pipeline_name = 'load_history' AND step = 'merge_silver' AND status = 'SUCCEEDED'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY finished_at DESC) = 1
),
confirmed AS (
  SELECT CONCAT('batch__', saved.run_id) AS backup_id, saved.finished_at,
    merged.snapshot_at, merged.window_start, merged.window_end, merged.rows_written AS expected_rows,
    'BATCH' AS source, CAST(NULL AS STRING) AS event_id,
    saved.gcs_uri, CAST(NULL AS STRING) AS model_version
  FROM journal AS saved
  JOIN merged USING (run_id)
  WHERE saved.pipeline_name = 'load_history' AND saved.step = 'backup_silver' AND saved.status = 'SUCCEEDED'

  UNION ALL

  SELECT CONCAT('iot__', event_id), finished_at, snapshot_at,
    TIMESTAMP(SAFE_CAST(REGEXP_EXTRACT(gcs_uri, r'/date=(\d{4}-\d{2}-\d{2})/') AS DATE)) AS window_start,
    TIMESTAMP_ADD(TIMESTAMP(SAFE_CAST(REGEXP_EXTRACT(gcs_uri, r'/date=(\d{4}-\d{2}-\d{2})/') AS DATE)),
      INTERVAL 1 DAY) AS window_end,
    1, 'SIMULATED_IOT', event_id, gcs_uri, model_version
  FROM journal
  WHERE pipeline_name = 'iot_process' AND step = 'backup_silver' AND status = 'SUCCEEDED'
)
SELECT confirmed.*
FROM confirmed
WHERE NOT EXISTS (
  SELECT 1 FROM journal AS published
  WHERE published.pipeline_name = 'publish_gold' AND published.step = 'publish_backup'
    AND published.status = 'SUCCEEDED' AND published.run_id = confirmed.backup_id
)
QUALIFY ROW_NUMBER() OVER (PARTITION BY backup_id ORDER BY finished_at, gcs_uri) = 1;

SET backup_count = (SELECT COUNT(*) FROM pending);

IF backup_count > 0 THEN
  ASSERT NOT EXISTS (
    SELECT 1 FROM pending
    WHERE backup_id IS NULL OR snapshot_at IS NULL OR window_start IS NULL OR window_end IS NULL
      OR expected_rows IS NULL OR (source = 'SIMULATED_IOT' AND model_version IS NULL)
  ) AS 'Une confirmation de sauvegarde Silver est incomplète';

  SET (slice_start, slice_end) = (SELECT AS STRUCT MIN(window_start), MAX(window_end) FROM pending);

  -- valid_from retrouve la version sauvegardée, même après une nouvelle correction dans Silver.
  CREATE TEMP TABLE confirmed_rows AS
  SELECT silver.*, pending.backup_id, pending.model_version
  FROM `${silver_table}` AS silver
  JOIN pending
    ON silver.source = pending.source
    AND silver.timestamp_utc >= pending.window_start AND silver.timestamp_utc < pending.window_end
    AND (
      (pending.source = 'BATCH' AND silver.valid_from = pending.snapshot_at)
      OR (pending.source = 'SIMULATED_IOT' AND silver.event_id = pending.event_id
        AND silver.valid_from <= pending.snapshot_at)
    )
  WHERE silver.timestamp_utc >= slice_start AND silver.timestamp_utc < slice_end;

  ASSERT NOT EXISTS (
    SELECT pending.backup_id
    FROM pending LEFT JOIN confirmed_rows USING (backup_id)
    GROUP BY pending.backup_id, pending.expected_rows
    HAVING COUNT(confirmed_rows.timestamp_utc) != pending.expected_rows
  ) AS 'Le nombre de lignes dans Silver diffère des confirmations de sauvegarde';

  SET rows_read = (SELECT COUNT(*) FROM confirmed_rows);

  CREATE TEMP TABLE observations AS
  SELECT confirmed_rows.*,
    CAST(FORMAT_TIMESTAMP('%Y%m%d%H', timestamp_utc, 'UTC') AS INT64) AS date_time_id,
    MOD(EXTRACT(DAYOFWEEK FROM timestamp_utc) + 5, 7) + 1 AS iso_day_of_week
  FROM confirmed_rows
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY country_code, timestamp_utc ORDER BY valid_from DESC, backup_id
  ) = 1;

  BEGIN TRANSACTION;

  IF rows_read > 0 THEN

    MERGE `${gold_dataset}.Dim_Date_Time` AS target
    USING (
      SELECT DISTINCT date_time_id, timestamp_utc, DATE(timestamp_utc) AS date_utc,
        EXTRACT(HOUR FROM timestamp_utc) AS hour_utc,
        EXTRACT(DAY FROM timestamp_utc) AS day_of_month, iso_day_of_week,
        ['Lundi', 'Mardi', 'Mercredi', 'Jeudi', 'Vendredi', 'Samedi', 'Dimanche']
          [ORDINAL(iso_day_of_week)] AS day_name,
        EXTRACT(MONTH FROM timestamp_utc) AS month_number,
        ['Janvier', 'Février', 'Mars', 'Avril', 'Mai', 'Juin', 'Juillet', 'Août', 'Septembre', 'Octobre', 'Novembre', 'Décembre']
          [ORDINAL(EXTRACT(MONTH FROM timestamp_utc))] AS month_name,
        EXTRACT(QUARTER FROM timestamp_utc) AS quarter,
        EXTRACT(YEAR FROM timestamp_utc) AS year, iso_day_of_week >= 6 AS is_weekend
      FROM observations
    ) AS incoming ON target.date_time_id = incoming.date_time_id
    WHEN MATCHED AND (target.day_name != incoming.day_name OR target.month_name != incoming.month_name
      OR target.is_weekend != incoming.is_weekend) THEN
      UPDATE SET day_name = incoming.day_name, month_name = incoming.month_name, is_weekend = incoming.is_weekend
    WHEN NOT MATCHED THEN INSERT ROW;

    MERGE `${gold_dataset}.Dim_Temperature` AS target
    USING (
      SELECT DISTINCT weather_key(value) AS temperature_id, value AS temperature_c,
        IF(value IS NULL, 'Inconnu', CASE WHEN value < 10 THEN 'Froid' WHEN value < 25 THEN 'Doux' ELSE 'Chaud' END) AS temperature_label
      FROM observations, UNNEST([temperature_5_city_mean_c, temperature_min_5_city_mean_c, temperature_max_5_city_mean_c]) AS value
    ) AS incoming ON target.temperature_id = incoming.temperature_id
    WHEN MATCHED AND target.temperature_label IS DISTINCT FROM incoming.temperature_label THEN
      UPDATE SET temperature_label = incoming.temperature_label
    WHEN NOT MATCHED THEN INSERT ROW;

    MERGE `${gold_dataset}.Dim_Pressure` AS target
    USING (
      SELECT DISTINCT weather_key(value) AS pressure_id, value AS pressure_hpa,
        IF(value IS NULL, 'Inconnu', CASE WHEN value < 1000 THEN 'Basse' WHEN value <= 1025 THEN 'Normale' ELSE 'Élevée' END) AS pressure_label
      FROM observations, UNNEST([pressure_5_city_mean_hpa]) AS value
    ) AS incoming ON target.pressure_id = incoming.pressure_id
    WHEN MATCHED AND target.pressure_label IS DISTINCT FROM incoming.pressure_label THEN
      UPDATE SET pressure_label = incoming.pressure_label
    WHEN NOT MATCHED THEN INSERT ROW;

    MERGE `${gold_dataset}.Dim_Humidity` AS target
    USING (
      SELECT DISTINCT weather_key(value) AS humidity_id, value AS humidity_pct,
        IF(value IS NULL, 'Inconnu', CASE WHEN value < 40 THEN 'Faible' WHEN value < 70 THEN 'Modérée' ELSE 'Élevée' END) AS humidity_label
      FROM observations, UNNEST([humidity_5_city_mean_pct]) AS value
    ) AS incoming ON target.humidity_id = incoming.humidity_id
    WHEN MATCHED AND target.humidity_label IS DISTINCT FROM incoming.humidity_label THEN
      UPDATE SET humidity_label = incoming.humidity_label
    WHEN NOT MATCHED THEN INSERT ROW;

    MERGE `${gold_dataset}.Dim_Wind_Speed` AS target
    USING (
      SELECT DISTINCT weather_key(value) AS wind_speed_id, value AS wind_speed_m_s,
        IF(value IS NULL, 'Inconnu', CASE WHEN value < 1 THEN 'Calme' WHEN value < 5 THEN 'Faible' WHEN value < 11 THEN 'Modéré' ELSE 'Fort' END) AS wind_speed_label
      FROM observations, UNNEST([wind_speed_5_city_mean_m_s]) AS value
    ) AS incoming ON target.wind_speed_id = incoming.wind_speed_id
    WHEN MATCHED AND target.wind_speed_label IS DISTINCT FROM incoming.wind_speed_label THEN
      UPDATE SET wind_speed_label = incoming.wind_speed_label
    WHEN NOT MATCHED THEN INSERT ROW;

    MERGE `${gold_dataset}.Dim_Wind_Direction` AS target
    USING (
      SELECT DISTINCT weather_key(value) AS wind_direction_id, value AS wind_direction_deg,
        IF(value IS NULL, 'Inconnu', ['Nord', 'Nord-Est', 'Est', 'Sud-Est', 'Sud', 'Sud-Ouest', 'Ouest', 'Nord-Ouest']
              [OFFSET(MOD(CAST(FLOOR((value + 22.5) / 45) AS INT64), 8))]) AS wind_direction_label
      FROM observations, UNNEST([wind_direction_5_city_mean_deg]) AS value
    ) AS incoming ON target.wind_direction_id = incoming.wind_direction_id
    WHEN MATCHED AND target.wind_direction_label IS DISTINCT FROM incoming.wind_direction_label THEN
      UPDATE SET wind_direction_label = incoming.wind_direction_label
    WHEN NOT MATCHED THEN INSERT ROW;

    MERGE `${gold_dataset}.Dim_Cloud_Cover` AS target
    USING (
      SELECT DISTINCT weather_key(value) AS cloud_cover_id, value AS cloud_cover_pct,
        IF(value IS NULL, 'Inconnu', CASE WHEN value < 25 THEN 'Faible' WHEN value < 75 THEN 'Modérée' ELSE 'Élevée' END) AS cloud_cover_label
      FROM observations, UNNEST([cloud_cover_5_city_mean_pct]) AS value
    ) AS incoming ON target.cloud_cover_id = incoming.cloud_cover_id
    WHEN MATCHED AND target.cloud_cover_label IS DISTINCT FROM incoming.cloud_cover_label THEN
      UPDATE SET cloud_cover_label = incoming.cloud_cover_label
    WHEN NOT MATCHED THEN INSERT ROW;

    MERGE `${gold_dataset}.Dim_Precipitation` AS target
    USING (
      SELECT DISTINCT precipitation_key(value, slot) AS precipitation_id,
        precipitation_type, duration_hours, value AS precipitation_mm,
        CASE WHEN value IS NULL THEN 'Inconnue' WHEN value = 0 THEN 'Aucune'
          WHEN value / duration_hours < 2 THEN 'Faible'
          WHEN value / duration_hours < 5 THEN 'Modérée' ELSE 'Forte' END AS precipitation_label
      FROM observations, UNNEST([
        STRUCT('rain' AS precipitation_type, 1 AS duration_hours, 1 AS slot, rain_1h_5_city_mean_mm AS value),
        STRUCT('rain', 3, 2, rain_3h_5_city_mean_mm),
        STRUCT('snow', 3, 3, snow_3h_5_city_mean_mm)
      ])
    ) AS incoming ON target.precipitation_id = incoming.precipitation_id
    WHEN MATCHED AND target.precipitation_label IS DISTINCT FROM incoming.precipitation_label THEN
      UPDATE SET precipitation_label = incoming.precipitation_label
    WHEN NOT MATCHED THEN INSERT ROW;

    MERGE `${gold_dataset}.Dim_Weather` AS target
    USING (
      SELECT COALESCE(weather_id_mode, 0) AS weather_code,
        IF(weather_id_mode IS NULL, 'Inconnue', COALESCE(weather_main_mode, 'Inconnue')) AS weather_main,
        IF(weather_id_mode IS NULL, 'Inconnue', COALESCE(weather_description_mode, 'Inconnue')) AS weather_description
      FROM observations
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY weather_id_mode ORDER BY valid_from DESC, timestamp_utc DESC, country_code
      ) = 1
    ) AS incoming ON target.weather_code = incoming.weather_code
    WHEN MATCHED AND (target.weather_main IS DISTINCT FROM incoming.weather_main
      OR target.weather_description IS DISTINCT FROM incoming.weather_description) THEN
      UPDATE SET weather_main = incoming.weather_main, weather_description = incoming.weather_description
    WHEN NOT MATCHED THEN INSERT ROW;

    MERGE `${gold_dataset}.Fact_Energy_KPI` AS target
    USING (
      SELECT country_code, timestamp_utc, date_time_id,
        weather_key(temperature_5_city_mean_c) AS temperature_mean_id,
        weather_key(temperature_min_5_city_mean_c) AS temperature_min_id,
        weather_key(temperature_max_5_city_mean_c) AS temperature_max_id,
        weather_key(pressure_5_city_mean_hpa) AS pressure_id,
        weather_key(humidity_5_city_mean_pct) AS humidity_id,
        weather_key(wind_speed_5_city_mean_m_s) AS wind_speed_id,
        weather_key(wind_direction_5_city_mean_deg) AS wind_direction_id,
        precipitation_key(rain_1h_5_city_mean_mm, 1) AS rain_1h_id,
        precipitation_key(rain_3h_5_city_mean_mm, 2) AS rain_3h_id,
        precipitation_key(snow_3h_5_city_mean_mm, 3) AS snow_3h_id,
        weather_key(cloud_cover_5_city_mean_pct) AS cloud_cover_id,
        COALESCE(weather_id_mode, 0) AS weather_code,
        generation_mw, pumping_consumption_mw, total_load_mw, total_load_forecast_mw,
        electricity_price_eur_mwh AS price_actual_eur_mwh,
        electricity_price_day_ahead_eur_mwh AS price_day_ahead_eur_mwh,
        source, event_id, model_version, valid_from AS silver_valid_from
      FROM observations
    ) AS incoming ON target.country_code = incoming.country_code AND target.timestamp_utc = incoming.timestamp_utc
      AND target.timestamp_utc >= slice_start AND target.timestamp_utc < slice_end
    WHEN MATCHED AND target.silver_valid_from < incoming.silver_valid_from THEN
      UPDATE SET
        date_time_id = incoming.date_time_id,
        temperature_mean_id = incoming.temperature_mean_id,
        temperature_min_id = incoming.temperature_min_id,
        temperature_max_id = incoming.temperature_max_id,
        pressure_id = incoming.pressure_id,
        humidity_id = incoming.humidity_id,
        wind_speed_id = incoming.wind_speed_id,
        wind_direction_id = incoming.wind_direction_id,
        rain_1h_id = incoming.rain_1h_id,
        rain_3h_id = incoming.rain_3h_id,
        snow_3h_id = incoming.snow_3h_id,
        cloud_cover_id = incoming.cloud_cover_id,
        weather_code = incoming.weather_code,
        generation_mw = incoming.generation_mw,
        pumping_consumption_mw = incoming.pumping_consumption_mw,
        total_load_mw = incoming.total_load_mw,
        total_load_forecast_mw = incoming.total_load_forecast_mw,
        price_actual_eur_mwh = incoming.price_actual_eur_mwh,
        price_day_ahead_eur_mwh = incoming.price_day_ahead_eur_mwh,
        source = incoming.source,
        event_id = incoming.event_id,
        model_version = incoming.model_version,
        silver_valid_from = incoming.silver_valid_from
    WHEN NOT MATCHED THEN INSERT ROW;

    SET rows_written = @@row_count;
  END IF;

  INSERT INTO `${runs_table}` (
    run_id, pipeline_name, step, status, started_at, finished_at, snapshot_at, window_start, window_end,
    rows_read, event_id, gcs_uri, model_version
  )
  SELECT backup_id, 'publish_gold', 'publish_backup', 'SUCCEEDED', @started_at, CURRENT_TIMESTAMP(),
    snapshot_at, window_start, window_end, expected_rows, event_id, gcs_uri, model_version
  FROM pending;

  COMMIT TRANSACTION;
END IF;

INSERT INTO `${runs_table}` (
  run_id, pipeline_name, step, status, started_at, finished_at, duration_ms,
  window_start, window_end, rows_read, rows_written, metrics
)
VALUES (
  @run_id, 'publish_gold', 'publish', IF(backup_count > 0, 'SUCCEEDED', 'SKIPPED'),
  @started_at, CURRENT_TIMESTAMP(), TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), @started_at, MILLISECOND),
  slice_start, slice_end, rows_read, rows_written, JSON_OBJECT('backups_published', backup_count)
);

SELECT backup_count, rows_read, rows_written;
