"""Normalisation du message et contrôles Great Expectations."""

import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext
from functools import cache
from pathlib import Path

import great_expectations as gx
import pandas as pd
import yaml

from price_predictor import TARGET


class Rejection(ValueError):
    def __init__(self, rule, field, explanation):
        super().__init__(explanation)
        self.rule = rule
        self.field = field


@cache
def rules():
    return yaml.safe_load(Path(__file__).with_name("quality_rules.yaml").read_text(encoding="utf-8"))


@cache
def columns():
    batch = yaml.safe_load(Path(__file__).with_name("batch_quality_rules.yaml").read_text(encoding="utf-8"))
    return {column["name"]: column for column in batch["columns"] if column["name"] != TARGET}


def identity(payload):
    event_id = payload.get("event_id")
    if not isinstance(event_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,100}", event_id):
        raise Rejection("invalid_event_id", "event_id", "Identifiant d’événement invalide")
    return event_id


def timestamp(value):
    try:
        instant = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if instant.tzinfo is not None:
            return instant.astimezone(timezone.utc)
    except (AttributeError, ValueError):
        pass
    raise Rejection("invalid_timestamp", "timestamp_utc", "Un horodatage avec fuseau horaire est requis")


def numeric(value):
    with localcontext() as context:
        context.prec = 38
        number = Decimal(str(value))
        if not number.is_finite() or abs(number) >= Decimal("1e29"):
            raise ValueError("Valeur hors du type NUMERIC BigQuery")
        result = number.quantize(Decimal("0.000000001"), rounding=ROUND_HALF_UP)
        if abs(result) >= Decimal("1e29"):
            raise ValueError("Arrondi hors du type NUMERIC BigQuery")
        return format(result, "f")


def normalize(payload):
    config = rules()
    event_id = identity(payload)
    for name in ("source", "schema_version"):
        if payload.get(name) != config[name]:
            raise Rejection("unexpected_value", name, f"{name} attendu : {config[name]}")
    observed = timestamp(payload.get("timestamp_utc"))
    if not timestamp(config["window_start"]) <= observed < timestamp(config["window_end"]):
        raise Rejection("iot_window", "timestamp_utc", "L’heure doit appartenir à la période 2018")
    if observed.replace(minute=0, second=0, microsecond=0) != observed:
        raise Rejection("timestamp_not_hour", "timestamp_utc", "La mesure doit correspondre à une heure entière")
    result = {"event_id": event_id, "source": config["source"], "schema_version": config["schema_version"],
              "timestamp_utc": observed.isoformat()}
    for name, field in columns().items():
        if name == "timestamp_utc":
            continue
        value = payload.get(name)
        if value is None or isinstance(value, str) and not value.strip():
            result[name] = None
            continue
        try:
            match field["type"]:
                case "STRING":
                    if not isinstance(value, str):
                        raise ValueError()
                    result[name] = value.strip().upper() if name == "country_code" else value.strip()
                case "NUMERIC":
                    result[name] = numeric(value)
                case "INTEGER":
                    number = Decimal(str(value))
                    if not number.is_finite() or not -(2 ** 63) <= number < 2 ** 63 or number != number.to_integral_value():
                        raise ValueError()
                    result[name] = int(number)
        except (InvalidOperation, ValueError):
            raise Rejection("invalid_type", name, f"Valeur incompatible avec le type {field['type']}") from None
    return result


@cache
def batch_definition():
    source = gx.get_context(mode="ephemeral").data_sources.add_pandas(name="iot")
    return source.add_dataframe_asset(name="observation").add_batch_definition_whole_dataframe("event")


def check_quality(observation):
    measured = {name: float(observation[name]) if field["type"] == "NUMERIC" and observation[name] is not None
                else observation[name] for name, field in columns().items()}
    batch = batch_definition().get_batch(batch_parameters={"dataframe": pd.DataFrame([measured])})
    for name, field in columns().items():
        expectations = []
        if field.get("required") or name == rules()["required_for_prediction"]:
            expectations.append(("required", gx.expectations.ExpectColumnValuesToNotBeNull(column=name)))
        if measured[name] is not None:
            if "allowed" in field:
                expectations.append(("allowed", gx.expectations.ExpectColumnValuesToBeInSet(
                    column=name, value_set=field["allowed"])))
            if "min" in field or "max" in field:
                expectations.append(("range", gx.expectations.ExpectColumnValuesToBeBetween(
                    column=name, min_value=field.get("min"), max_value=field.get("max"),
                    strict_max=field.get("strict_max", False))))
        for rule, expectation in expectations:
            if not batch.validate(expectation).success:
                raise Rejection(f"{name}.{rule}", name, f"Échec du contrôle qualité {rule}")
