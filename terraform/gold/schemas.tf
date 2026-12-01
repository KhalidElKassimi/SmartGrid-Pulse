locals {
  columns = {
    Dim_Date_Time = [
      "date_time_id:INT64",
      "timestamp_utc:TIMESTAMP",
      "date_utc:DATE",
      "hour_utc:INT64",
      "day_of_month:INT64",
      "iso_day_of_week:INT64",
      "day_name:STRING",
      "month_number:INT64",
      "month_name:STRING",
      "quarter:INT64",
      "year:INT64",
      "is_weekend:BOOL",
    ]
    Dim_Temperature = [
      "temperature_id:INT64",
      "temperature_c:NUMERIC?",
      "temperature_label:STRING",
    ]
    Dim_Pressure = [
      "pressure_id:INT64",
      "pressure_hpa:NUMERIC?",
      "pressure_label:STRING",
    ]
    Dim_Humidity = [
      "humidity_id:INT64",
      "humidity_pct:NUMERIC?",
      "humidity_label:STRING",
    ]
    Dim_Wind_Speed = [
      "wind_speed_id:INT64",
      "wind_speed_m_s:NUMERIC?",
      "wind_speed_label:STRING",
    ]
    Dim_Wind_Direction = [
      "wind_direction_id:INT64",
      "wind_direction_deg:NUMERIC?",
      "wind_direction_label:STRING",
    ]
    Dim_Precipitation = [
      "precipitation_id:INT64",
      "precipitation_type:STRING",
      "duration_hours:INT64",
      "precipitation_mm:NUMERIC?",
      "precipitation_label:STRING",
    ]
    Dim_Cloud_Cover = [
      "cloud_cover_id:INT64",
      "cloud_cover_pct:NUMERIC?",
      "cloud_cover_label:STRING",
    ]
    Dim_Weather = [
      "weather_code:INT64",
      "weather_main:STRING",
      "weather_description:STRING",
    ]
    Fact_Energy_KPI = [
      "country_code:STRING",
      "timestamp_utc:TIMESTAMP",
      "date_time_id:INT64",
      "temperature_mean_id:INT64",
      "temperature_min_id:INT64",
      "temperature_max_id:INT64",
      "pressure_id:INT64",
      "humidity_id:INT64",
      "wind_speed_id:INT64",
      "wind_direction_id:INT64",
      "rain_1h_id:INT64",
      "rain_3h_id:INT64",
      "snow_3h_id:INT64",
      "cloud_cover_id:INT64",
      "weather_code:INT64",
      "generation_mw:NUMERIC?",
      "pumping_consumption_mw:NUMERIC?",
      "total_load_mw:NUMERIC?",
      "total_load_forecast_mw:NUMERIC?",
      "price_actual_eur_mwh:NUMERIC?",
      "price_day_ahead_eur_mwh:NUMERIC?",
      "source:STRING",
      "event_id:STRING?",
      "model_version:STRING?",
      "silver_valid_from:TIMESTAMP",
    ]
  }

  schemas = {
    for table, fields in local.columns : table => [
      for field in fields : {
        name     = split(":", field)[0]
        type     = trimsuffix(split(":", field)[1], "?")
        nullable = endswith(field, "?")
      }
    ]
  }

  descriptions = {
    Dim_Date_Time      = "Calendrier horaire en UTC."
    Dim_Temperature    = "Températures exactes en degrés Celsius et libellés."
    Dim_Pressure       = "Précision de la pression atmosphérique en hPa et libellés."
    Dim_Humidity       = "Humidité relative en pourcentage et libellés."
    Dim_Wind_Speed     = "Vitesses du vent en m/s et libellés."
    Dim_Wind_Direction = "Directions du vent en degrés et libellés."
    Dim_Precipitation  = "Pluie et neige en mm par durée de mesure."
    Dim_Cloud_Cover    = "Couverture nuageuse en pourcentage et libellés."
    Dim_Weather        = "Conditions météo dominantes."
    Fact_Energy_KPI    = "Indicateurs et prix d'électricité par pays et heure UTC."
  }
}
