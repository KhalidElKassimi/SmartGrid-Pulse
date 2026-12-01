locals {
  bq_hour = [
    { name = "country_code", type = "STRING", mode = "REQUIRED" },
    { name = "timestamp_utc", type = "TIMESTAMP", mode = "REQUIRED" },
  ]

  bq_energy = [
    { name = "generation_mw", type = "NUMERIC", mode = "NULLABLE" },
    { name = "pumping_consumption_mw", type = "NUMERIC", mode = "NULLABLE" },
    { name = "total_load_mw", type = "NUMERIC", mode = "NULLABLE" },
    { name = "electricity_price_eur_mwh", type = "NUMERIC", mode = "NULLABLE" },
    { name = "total_load_forecast_mw", type = "NUMERIC", mode = "NULLABLE" },
    { name = "electricity_price_day_ahead_eur_mwh", type = "NUMERIC", mode = "NULLABLE" },
  ]

  bq_weather = [
    { name = "temperature_5_city_mean_c", type = "NUMERIC", mode = "NULLABLE" },
    { name = "temperature_min_5_city_mean_c", type = "NUMERIC", mode = "NULLABLE" },
    { name = "temperature_max_5_city_mean_c", type = "NUMERIC", mode = "NULLABLE" },
    { name = "pressure_5_city_mean_hpa", type = "NUMERIC", mode = "NULLABLE" },
    { name = "humidity_5_city_mean_pct", type = "NUMERIC", mode = "NULLABLE" },
    { name = "wind_speed_5_city_mean_m_s", type = "NUMERIC", mode = "NULLABLE" },
    { name = "rain_1h_5_city_mean_mm", type = "NUMERIC", mode = "NULLABLE" },
    { name = "rain_3h_5_city_mean_mm", type = "NUMERIC", mode = "NULLABLE" },
    { name = "snow_3h_5_city_mean_mm", type = "NUMERIC", mode = "NULLABLE" },
    { name = "cloud_cover_5_city_mean_pct", type = "NUMERIC", mode = "NULLABLE" },
    { name = "wind_direction_5_city_mean_deg", type = "NUMERIC", mode = "NULLABLE" },
    { name = "weather_id_mode", type = "INTEGER", mode = "NULLABLE" },
    { name = "weather_main_mode", type = "STRING", mode = "NULLABLE" },
    { name = "weather_description_mode", type = "STRING", mode = "NULLABLE" },
    { name = "weather_icon_mode", type = "STRING", mode = "NULLABLE" },
  ]

  bq_observation_history = [
    { name = "event_id", type = "STRING", mode = "NULLABLE" },
    { name = "source", type = "STRING", mode = "REQUIRED" },
    { name = "valid_from", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "valid_to", type = "TIMESTAMP", mode = "NULLABLE" },
    { name = "is_current", type = "BOOLEAN", mode = "REQUIRED" },
  ]

  # Les messages IoT version 3 portent le prix du lendemain. Le prix réel sert de cible historique.
  bq_iot_energy = [for field in local.bq_energy : field if field.name != "electricity_price_eur_mwh"]

  bq_schemas = {
    "bronze.streaming_raw_events" = jsonencode([
      { name = "subscription_name", type = "STRING", mode = "REQUIRED" },
      { name = "message_id", type = "STRING", mode = "REQUIRED" },
      { name = "publish_time", type = "TIMESTAMP", mode = "REQUIRED" },
      { name = "data", type = "JSON", mode = "REQUIRED" },
      { name = "attributes", type = "JSON", mode = "NULLABLE" },
    ])

    "staging.iot_observations_clean" = jsonencode(concat(local.bq_hour, [
      { name = "event_id", type = "STRING", mode = "REQUIRED" },
      { name = "schema_version", type = "STRING", mode = "REQUIRED" },
      { name = "source", type = "STRING", mode = "REQUIRED" },
      { name = "prepared_at", type = "TIMESTAMP", mode = "REQUIRED" },
    ], local.bq_iot_energy, local.bq_weather))

    "silver.energy_weather_clean" = jsonencode(concat([
      { name = "timestamp_utc", type = "TIMESTAMP", mode = "REQUIRED" },
      { name = "country_code", type = "STRING", mode = "REQUIRED" },
    ], local.bq_energy, local.bq_weather, local.bq_observation_history))

    "ops.pipeline_runs" = jsonencode([
      { name = "run_id", type = "STRING", mode = "REQUIRED" },
      { name = "pipeline_name", type = "STRING", mode = "REQUIRED" },
      { name = "step", type = "STRING", mode = "REQUIRED" },
      { name = "status", type = "STRING", mode = "REQUIRED" },
      { name = "started_at", type = "TIMESTAMP", mode = "REQUIRED" },
      { name = "finished_at", type = "TIMESTAMP", mode = "NULLABLE" },
      { name = "snapshot_at", type = "TIMESTAMP", mode = "NULLABLE" },
      { name = "window_start", type = "TIMESTAMP", mode = "NULLABLE" },
      { name = "window_end", type = "TIMESTAMP", mode = "NULLABLE" },
      { name = "duration_ms", type = "INTEGER", mode = "NULLABLE" },
      { name = "rows_read", type = "INTEGER", mode = "NULLABLE" },
      { name = "rows_written", type = "INTEGER", mode = "NULLABLE" },
      { name = "rows_rejected", type = "INTEGER", mode = "NULLABLE" },
      { name = "duplicate_rows", type = "INTEGER", mode = "NULLABLE" },
      { name = "event_id", type = "STRING", mode = "NULLABLE" },
      { name = "gcs_uri", type = "STRING", mode = "NULLABLE" },
      { name = "backup_status", type = "STRING", mode = "NULLABLE" },
      { name = "model_version", type = "STRING", mode = "NULLABLE" },
      { name = "error_message", type = "STRING", mode = "NULLABLE" },
      { name = "metrics", type = "JSON", mode = "NULLABLE" },
    ])

    "ops.data_quality_rejects" = jsonencode([
      { name = "reject_id", type = "STRING", mode = "REQUIRED" },
      { name = "run_id", type = "STRING", mode = "REQUIRED" },
      { name = "pipeline_name", type = "STRING", mode = "REQUIRED" },
      { name = "step", type = "STRING", mode = "REQUIRED" },
      { name = "rejected_at", type = "TIMESTAMP", mode = "REQUIRED" },
      { name = "rule_id", type = "STRING", mode = "REQUIRED" },
      { name = "reason", type = "STRING", mode = "REQUIRED" },
      { name = "event_id", type = "STRING", mode = "NULLABLE" },
      { name = "country_code", type = "STRING", mode = "NULLABLE" },
      { name = "field_name", type = "STRING", mode = "NULLABLE" },
      { name = "gcs_uri", type = "STRING", mode = "NULLABLE" },
      { name = "timestamp_utc", type = "TIMESTAMP", mode = "NULLABLE" },
      { name = "payload", type = "JSON", mode = "NULLABLE" },
    ])

  }
}
