"""Contrat commun de préparation et de prédiction du prix à l’heure H."""

import math
from datetime import datetime, timezone


TARGET = "electricity_price_eur_mwh"
BASELINE = "electricity_price_day_ahead_eur_mwh"
INPUT_COLUMNS = (
    BASELINE,
    "generation_mw",
    "pumping_consumption_mw",
    "total_load_mw",
    "total_load_forecast_mw",
    "temperature_5_city_mean_c",
    "humidity_5_city_mean_pct",
    "wind_speed_5_city_mean_m_s",
)
FEATURES = INPUT_COLUMNS + (
    "hour_sin", "hour_cos", "weekday_sin", "weekday_cos", "temperature_squared",
)
WEATHER_COLUMNS = (
    "pressure_5_city_mean_hpa",
    "cloud_cover_5_city_mean_pct",
    "temperature_min_5_city_mean_c",
    "temperature_max_5_city_mean_c",
    "wind_direction_5_city_mean_deg",
    "rain_1h_5_city_mean_mm",
    "snow_3h_5_city_mean_mm",
)
LIGHTGBM_INPUT_COLUMNS = INPUT_COLUMNS + WEATHER_COLUMNS
LIGHTGBM_FEATURES = FEATURES + (
    "pressure_5_city_mean_hpa", "cloud_cover_5_city_mean_pct", "temperature_range_c",
    "wind_direction_sin", "wind_direction_cos", "rain_1h_5_city_mean_mm", "snow_3h_5_city_mean_mm",
    "load_forecast_error_mw", "net_production_minus_load_mw", "day_of_year_sin", "day_of_year_cos",
)


def finite_number(value):
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def utc_time(observed_at):
    if isinstance(observed_at, str):
        observed_at = datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
    if observed_at.tzinfo is None:
        raise ValueError("timestamp_utc doit préciser le fuseau horaire")
    return observed_at.astimezone(timezone.utc)


def feature_values(observed_at, inputs):
    observed_at = utc_time(observed_at)
    values = [finite_number(value) for value in inputs]
    hour = math.tau * observed_at.hour / 24
    weekday = math.tau * observed_at.weekday() / 7
    temperature = values[INPUT_COLUMNS.index("temperature_5_city_mean_c")]
    return values + [
        math.sin(hour), math.cos(hour), math.sin(weekday), math.cos(weekday),
        None if temperature is None else temperature ** 2,
    ]


def lightgbm_features(observed_at, inputs):
    observed_at = utc_time(observed_at)
    base = feature_values(observed_at, inputs[:len(INPUT_COLUMNS)])
    pressure, clouds, low, high, wind, rain, snow = (
        finite_number(value) for value in inputs[len(INPUT_COLUMNS):]
    )
    _, generation, pumping, load, forecast, *_ = base
    direction = math.radians(wind) if wind is not None else None
    season = (observed_at.timetuple().tm_yday - 1) * math.tau / 365.25
    return base + [
        pressure, clouds, high - low if low is not None and high is not None else None,
        math.sin(direction) if direction is not None else None,
        math.cos(direction) if direction is not None else None,
        rain, snow, load - forecast if load is not None and forecast is not None else None,
        generation - pumping - load if None not in (generation, pumping, load) else None,
        math.sin(season), math.cos(season),
    ]


def tree_value(node, inputs):
    while isinstance(node, list):
        index, threshold, left, right = node
        node = left if inputs[index] <= threshold else right
    return node


def component_price(values, model):
    version = model["schema_version"]
    filled = [median if value is None else value for value, median in zip(values, model["medians"], strict=True)]
    linear_correction = math.fsum(value * coef for value, coef in zip(filled, model["coefficients"], strict=True))
    linear_price = values[0] + model["intercept"] + linear_correction
    if version == 1:
        return linear_price
    tree_correction = math.fsum(
        weight * tree_value(tree, filled)
        for weight, tree in zip(model["tree_weights"], model["trees"], strict=True)
    )
    return linear_price + model["tree_share"] * (values[0] + tree_correction - linear_price)


def lightgbm_tree_value(node, values):
    while isinstance(node, list):
        index, threshold, missing_left, left, right = node
        value = values[index]
        go_left = missing_left if value is None else value <= threshold
        node = left if go_left else right
    return node


def predict_price(payload, model):
    version = model["schema_version"]
    expected = LIGHTGBM_FEATURES if version in (4, 5) else FEATURES
    if version not in (1, 2, 3, 4, 5) or model["features"] != list(expected):
        raise ValueError("Contrat du modèle incompatible")
    if version in (4, 5):
        values = lightgbm_features(payload["timestamp_utc"], [payload.get(name) for name in LIGHTGBM_INPUT_COLUMNS])
    else:
        values = feature_values(payload["timestamp_utc"], [payload.get(name) for name in INPUT_COLUMNS])
    if values[0] is None:
        raise ValueError(f"{BASELINE} doit contenir un nombre")
    if version == 5:
        filled = [median if value is None else value for value, median in zip(values, model["medians"], strict=True)]
        correction = math.fsum(
            weight * tree_value(tree, filled)
            for weight, tree in zip(model["tree_weights"], model["trees"], strict=True)
        )
        return values[0] + correction
    if version == 4:
        residual, direct = model["components"]
        correction = math.fsum(lightgbm_tree_value(tree, values) for tree in residual["trees"])
        direct_price = math.fsum(lightgbm_tree_value(tree, values) for tree in direct["trees"])
        return (values[0] + correction + direct_price) / 2
    if version == 3:
        uniform, recent = model["components"]
        return (component_price(values, uniform) + component_price(values, recent)) / 2
    return component_price(values, model)
