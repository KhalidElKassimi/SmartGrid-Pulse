"""Calibre sur 2015–2016 et valide sur 2017 une estimation avec le prix réel précédent."""

import argparse
import csv
import json
from datetime import datetime, timedelta, timezone
from math import sqrt
from pathlib import Path
from typing import NamedTuple

from price_predictor import BASELINE, TARGET, predict_price


PROJECT = Path(__file__).resolve().parents[1]
HISTORICAL = PROJECT / "data/raw_batch_data/energy_temperature_2015_2017.csv"


class Prices(NamedTuple):
    actual: float
    day_ahead: float


class Example(NamedTuple):
    current: Prices
    previous: Prices


def utc(value):
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        raise ValueError(f"Fuseau horaire manquant pour {value}")
    return timestamp.astimezone(timezone.utc)


def index_prices(rows):
    prices = {}
    for row in rows:
        key = row["country_code"], utc(row["timestamp_utc"])
        if key in prices:
            raise ValueError(f"Heure en double dans le CSV historique pour {key}")
        prices[key] = Prices(float(row[TARGET]), float(row[BASELINE]))
    return prices


def hourly_examples(rows, prices, delay_hours):
    examples = []
    delay = timedelta(hours=delay_hours)
    for row in rows:
        country = row["country_code"]
        hour = utc(row["timestamp_utc"])
        previous = prices.get((country, hour - delay))
        if previous is not None:
            examples.append(Example(prices[country, hour], previous))
    return examples


def estimate_price(day_ahead, previous, coefficient):
    return previous.actual + coefficient * (day_ahead - previous.day_ahead)


def scores(errors):
    errors = list(errors)
    if not errors:
        raise ValueError("Aucune heure disponible pour l’évaluation")
    return {
        "mae": sum(abs(error) for error in errors) / len(errors),
        "rmse": sqrt(sum(error ** 2 for error in errors) / len(errors)),
    }


def evaluate(examples, coefficient):
    return scores(estimate_price(item.current.day_ahead, item.previous, coefficient) - item.current.actual
                  for item in examples)


def calibrate(examples):
    reference = scores(item.current.day_ahead - item.current.actual for item in examples)
    if reference["mae"] == 0:
        return 1.0

    def objective(coefficient):
        metrics = evaluate(examples, coefficient)
        return metrics["mae"] / reference["mae"] + metrics["rmse"] / reference["rmse"]

    return min((percent / 100 for percent in range(101)), key=objective)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--comparison-model", type=Path, help="JSON d’un modèle à évaluer sur les mêmes heures.")
    args = parser.parse_args()

    with HISTORICAL.open(encoding="utf-8-sig", newline="") as handle:
        historical = list(csv.DictReader(handle))
    training = [row for row in historical if row["timestamp_utc"][:4] in ("2015", "2016")]
    validation = [row for row in historical if row["timestamp_utc"].startswith("2017-")]

    calibration = hourly_examples(training, index_prices(training), delay_hours=1)
    coefficient = calibrate(calibration)
    prices = index_prices(training + validation)
    period = {}
    for delay in (1, 2):
        examples = hourly_examples(validation, prices, delay)
        period[f"h_minus_{delay}"] = {"rows": len(examples), **evaluate(examples, coefficient)}
    if args.comparison_model:
        comparison = json.loads(args.comparison_model.read_text(encoding="utf-8"))
        period["comparison_model"] = {
            "rows": len(validation),
            **scores(predict_price(row, comparison) - float(row[TARGET]) for row in validation),
        }
    report = {"coefficient": coefficient, "training_rows": len(calibration), "periods": {"2017": period}}
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
