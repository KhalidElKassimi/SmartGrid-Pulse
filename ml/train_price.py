"""Entraîne un modèle Spark ML et calcule les métriques de validation."""

import argparse
import json
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from math import isfinite
from pathlib import Path
from string import Template
from tempfile import TemporaryDirectory
from urllib.parse import urlparse

from google.api_core.exceptions import PreconditionFailed
from google.cloud import bigquery, storage
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from price_predictor import (BASELINE, LIGHTGBM_FEATURES, LIGHTGBM_INPUT_COLUMNS, TARGET,
                             lightgbm_features, predict_price)


TRAIN_START = "2015-01-01"
VALIDATION_START = "2017-01-01"
VALIDATION_END = "2018-01-01"
MINIMUM_ROWS = 1000
MODEL_FILE = "price_model.json"
BOOSTING_PARAMETERS = {"maxIter": 100, "maxDepth": 5, "maxBins": 32, "stepSize": 0.05, "seed": 17}


def blob(client, uri):
    path = urlparse(uri)
    return client.bucket(path.netloc).blob(path.path.lstrip("/"))


def put_json(client, uri, data):
    blob(client, uri).upload_from_string(json.dumps(data, allow_nan=False), content_type="application/json",
                                        if_generation_match=0)


def read_silver(spark, args):
    schema = StructType([
        StructField("timestamp_utc", TimestampType(), False),
        StructField("country_code", StringType(), False),
        *[StructField(name, DoubleType()) for name in (*LIGHTGBM_INPUT_COLUMNS, TARGET)],
    ])
    sql = Path(__file__).with_name("training_rows.sql").read_text(encoding="utf-8")
    statement = Template(sql).substitute(
        silver_table=args.silver_table, target=TARGET, baseline=BASELINE,
        numeric_fields=",\n  ".join(f"CAST(`{name}` AS FLOAT64) AS `{name}`" for name in (*LIGHTGBM_INPUT_COLUMNS, TARGET)),
    )
    config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("snapshot_at", "TIMESTAMP", datetime.fromisoformat(args.snapshot_at)),
        bigquery.ScalarQueryParameter("train_start", "TIMESTAMP", datetime.fromisoformat(TRAIN_START).replace(tzinfo=timezone.utc)),
        bigquery.ScalarQueryParameter("validation_end", "TIMESTAMP", datetime.fromisoformat(VALIDATION_END).replace(tzinfo=timezone.utc)),
    ])
    project = args.silver_table.split(".", 1)[0]
    rows = bigquery.Client(project=project, location=args.region).query(statement, job_config=config).result(timeout=600)
    names = schema.fieldNames()
    return spark.createDataFrame((tuple(row[name] for name in names) for row in rows), schema)


def observed_features(epoch, *values):
    return lightgbm_features(datetime.fromtimestamp(epoch, timezone.utc), values)


def export_node(node):
    kind = node.getClass().getSimpleName()
    if kind == "LeafNode":
        return node.prediction()
    if kind != "InternalNode" or node.split().getClass().getSimpleName() != "ContinuousSplit":
        raise ValueError("Type de nœud Spark ML incompatible avec le format d’inférence")
    split = node.split()
    return [split.featureIndex(), split.threshold(), export_node(node.leftChild()), export_node(node.rightChild())]


def score_predictions(frame, predictions):
    aggregates = [F.count("*").alias("rows")]
    for name, column in predictions.items():
        error = F.col(column) - F.col(TARGET)
        aggregates.extend((F.avg(F.abs(error)).alias(f"{name}_mae"),
                           F.sqrt(F.avg(error * error)).alias(f"{name}_rmse")))
    buckets = (frame.withColumn("month", F.date_format("timestamp_utc", "yyyy-MM"))
               .rollup("month").agg(*aggregates).orderBy("month").collect())
    scores_by_period = {}
    for bucket in buckets:
        scores = {}
        for name in predictions:
            metrics = {metric: bucket[f"{name}_{metric}"] for metric in ("mae", "rmse")}
            if any(value is None or not isfinite(value) for value in metrics.values()):
                raise ValueError(f"Métriques invalides pour {name} sur la période {bucket.month or 'complète'}")
            scores[name] = metrics
        scores_by_period[bucket.month] = {"rows": bucket.rows, "metrics": scores}
    return scores_by_period.pop(None)["metrics"], scores_by_period


def should_promote(metrics):
    candidate = metrics["candidate"]
    return all(candidate["mae"] < reference["mae"] and candidate["rmse"] <= reference["rmse"]
               for name, reference in metrics.items() if name != "candidate")


def fit_spark(training, validation, feature_columns, output_dir):
    quantiles = training.approxQuantile(feature_columns, [0.5], 0.001)
    if any(not values for values in quantiles):
        missing = [name for name, values in zip(LIGHTGBM_FEATURES, quantiles, strict=True) if not values]
        raise ValueError(f"Variables sans valeur d'entraînement : {', '.join(missing)}")
    medians = [values[0] for values in quantiles]
    fill = dict(zip(feature_columns, medians, strict=True))
    assembler = VectorAssembler(inputCols=feature_columns, outputCol="features")
    train_vectors = assembler.transform(training.na.fill(fill)).withColumn("label", F.col(TARGET) - F.col(BASELINE))
    validation_vectors = assembler.transform(validation.na.fill(fill))
    model = GBTRegressor(**BOOSTING_PARAMETERS).fit(train_vectors)
    model.write().save(str(output_dir / "spark_model"))
    predictor = {
        "schema_version": 5, "features": list(LIGHTGBM_FEATURES), "medians": medians,
        "trees": [export_node(tree._java_obj.rootNode()) for tree in model.trees],
        "tree_weights": list(model.treeWeights),
    }
    return json.dumps(predictor, allow_nan=False), model.transform(validation_vectors)


def evaluate_and_save(spark, client, args, output_dir):
    source = read_silver(spark, args).cache()
    if source.groupBy("country_code", "timestamp_utc").count().where("count > 1").limit(1).count():
        raise ValueError("Plusieurs versions Silver valides à la date du point de reprise")

    features = F.udf(observed_features, "array<double>")
    transformed = source.withColumn("values", features(F.unix_timestamp("timestamp_utc"), *LIGHTGBM_INPUT_COLUMNS))
    feature_columns = [f"feature_{index}" for index in range(len(LIGHTGBM_FEATURES))]
    prepared = transformed.select("timestamp_utc", "country_code", BASELINE, TARGET,
                                  *[F.col("values")[i].alias(name) for i, name in enumerate(feature_columns)]).cache()
    split = F.lit(VALIDATION_START).cast("timestamp")
    training = prepared.where(F.col("timestamp_utc") < split)
    validation = prepared.where(F.col("timestamp_utc") >= split)
    holdout = source.where(F.col("timestamp_utc") >= split).orderBy("timestamp_utc", "country_code").select(
        F.date_format("timestamp_utc", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("timestamp_utc"),
        TARGET, *LIGHTGBM_INPUT_COLUMNS,
    ).collect()
    training_count, validation_count = training.count(), len(holdout)
    if min(training_count, validation_count) < MINIMUM_ROWS:
        raise ValueError("Volume insuffisant pour l’entraînement ou la validation")

    model_json, native = fit_spark(training, validation, feature_columns, output_dir)
    native_prices = [row[BASELINE] + row.prediction for row in
                     native.orderBy("timestamp_utc", "country_code").select(BASELINE, "prediction").collect()]
    predictor = json.loads(model_json)
    payloads = [row.asDict() for row in holdout]
    portable_prices = [predict_price(payload, predictor) for payload in payloads]
    if not all(isfinite(value) for value in portable_prices + native_prices):
        raise ValueError("Prédiction non finie pendant la validation")
    max_error = max(abs(portable - native) for portable, native in zip(portable_prices, native_prices, strict=True))
    if not isfinite(max_error) or max_error > 1e-6:
        raise ValueError("La prédiction du JSON diffère du résultat Spark ML")

    predictions = {"candidate": "candidate", "day_ahead": BASELINE}
    rows = [
        {"timestamp_utc": datetime.fromisoformat(row.timestamp_utc), BASELINE: row[BASELINE], TARGET: row[TARGET],
         "candidate": price}
        for row, price in zip(holdout, portable_prices, strict=True)
    ]
    if args.active_predictor:
        active = json.loads(blob(client, args.active_predictor).download_as_text())
        for row, payload in zip(rows, payloads, strict=True):
            row["active"] = predict_price(payload, active)
        predictions["active"] = "active"
    metrics, monthly_metrics = score_predictions(spark.createDataFrame(rows), predictions)

    prepared.withColumn("date", F.to_date("timestamp_utc")).repartition("date").write.partitionBy("date").parquet(
        str(output_dir / "features"))
    folder = output_dir / "predictor"
    folder.mkdir()
    (folder / MODEL_FILE).write_text(model_json, encoding="utf-8")
    return {
        "snapshot_at": args.snapshot_at, "silver_table": args.silver_table,
        "training_end_exclusive": VALIDATION_START, "training_start": TRAIN_START,
        "validation_start": VALIDATION_START, "validation_end_exclusive": VALIDATION_END,
        "training_rows": training_count, "validation_rows": validation_count,
        "algorithm": "spark_ml_gbt_regressor",
        "algorithm_parameters": BOOSTING_PARAMETERS,
        "metrics": metrics, "monthly_metrics": monthly_metrics,
        "approved": should_promote(metrics), "max_parity_error": max_error,
    }


def upload_artifacts(client, folder, uri):
    def upload(path):
        destination = f"{uri}/{path.relative_to(folder).as_posix()}"
        blob(client, destination).upload_from_filename(path, if_generation_match=0, timeout=60)

    files = (path for path in folder.rglob("*") if path.is_file() and not path.name.startswith("."))
    with ThreadPoolExecutor(max_workers=8) as executor:
        for _ in executor.map(upload, files):
            pass


def main():
    parser = argparse.ArgumentParser()
    for name in ("silver-table", "snapshot-at", "region", "features-uri", "output-uri", "report-uri"):
        parser.add_argument(f"--{name}", required=True)
    parser.add_argument("--active-predictor")
    args = parser.parse_args()
    client = storage.Client()
    if blob(client, args.report_uri).exists():
        return
    execution = os.environ["CLOUD_RUN_EXECUTION"]
    output_uri = f"{args.output_uri}/attempt={execution}"
    features_uri = f"{args.features_uri}/attempt={execution}"
    artifact_uri = f"{output_uri}/predictor"
    with TemporaryDirectory(prefix="smartgrid-train-") as directory:
        output_dir = Path(directory)
        spark = (SparkSession.builder.master("local[2]").appName("smartgrid-train-price")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "8")
                 .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
                 .config("spark.ui.enabled", "false")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("WARN")
        try:
            report = evaluate_and_save(spark, client, args, output_dir)
        finally:
            spark.stop()
        upload_artifacts(client, output_dir / "features", features_uri)
        upload_artifacts(client, output_dir / "spark_model", f"{output_uri}/spark_model")
        upload_artifacts(client, output_dir / "predictor", artifact_uri)
    report.update(
        artifact_uri=artifact_uri, predictor_uri=f"{artifact_uri}/{MODEL_FILE}", features_uri=features_uri,
        spark_model_uri=f"{output_uri}/spark_model", cloud_run_execution=execution,
    )
    try:
        put_json(client, args.report_uri, report)
    except PreconditionFailed:
        # Le premier essai complet publie le rapport de référence.
        pass


if __name__ == "__main__":
    main()
