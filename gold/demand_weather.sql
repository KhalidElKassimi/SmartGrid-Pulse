SELECT
  fact.country_code, fact.timestamp_utc, calendar.date_utc, calendar.hour_utc,
  calendar.day_name, calendar.month_number, calendar.month_name, calendar.quarter,
  calendar.year, calendar.is_weekend,
  fact.generation_mw, fact.pumping_consumption_mw, fact.total_load_mw, fact.total_load_forecast_mw,
  fact.price_actual_eur_mwh, fact.price_day_ahead_eur_mwh,
  mean_temperature.temperature_c AS temperature_c,
  mean_temperature.temperature_label AS temperature_label,
  min_temperature.temperature_c AS temperature_min_c,
  max_temperature.temperature_c AS temperature_max_c,
  pressure.pressure_hpa, pressure.pressure_label,
  humidity.humidity_pct, humidity.humidity_label,
  wind_speed.wind_speed_m_s, wind_speed.wind_speed_label,
  wind_direction.wind_direction_deg, wind_direction.wind_direction_label,
  rain_1h.precipitation_mm AS rain_1h_mm,
  rain_3h.precipitation_mm AS rain_3h_mm,
  snow_3h.precipitation_mm AS snow_3h_mm,
  clouds.cloud_cover_pct, clouds.cloud_cover_label,
  condition.weather_code, condition.weather_main, condition.weather_description,
  fact.source, fact.event_id, fact.model_version
FROM `${gold_dataset}.Fact_Energy_KPI` AS fact
JOIN `${gold_dataset}.Dim_Date_Time` AS calendar USING (date_time_id)
JOIN `${gold_dataset}.Dim_Temperature` AS mean_temperature
  ON fact.temperature_mean_id = mean_temperature.temperature_id
JOIN `${gold_dataset}.Dim_Temperature` AS min_temperature
  ON fact.temperature_min_id = min_temperature.temperature_id
JOIN `${gold_dataset}.Dim_Temperature` AS max_temperature
  ON fact.temperature_max_id = max_temperature.temperature_id
JOIN `${gold_dataset}.Dim_Pressure` AS pressure USING (pressure_id)
JOIN `${gold_dataset}.Dim_Humidity` AS humidity USING (humidity_id)
JOIN `${gold_dataset}.Dim_Wind_Speed` AS wind_speed USING (wind_speed_id)
JOIN `${gold_dataset}.Dim_Wind_Direction` AS wind_direction USING (wind_direction_id)
JOIN `${gold_dataset}.Dim_Precipitation` AS rain_1h ON fact.rain_1h_id = rain_1h.precipitation_id
JOIN `${gold_dataset}.Dim_Precipitation` AS rain_3h ON fact.rain_3h_id = rain_3h.precipitation_id
JOIN `${gold_dataset}.Dim_Precipitation` AS snow_3h ON fact.snow_3h_id = snow_3h.precipitation_id
JOIN `${gold_dataset}.Dim_Cloud_Cover` AS clouds USING (cloud_cover_id)
JOIN `${gold_dataset}.Dim_Weather` AS condition USING (weather_code)
