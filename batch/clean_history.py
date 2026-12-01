"""Cloud Run Job. Normalise le CSV avec Spark local et publie les résultats dans GCS."""
import argparse
import json
import os
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlparse

import great_expectations as gx
import yaml
from google.api_core.exceptions import PreconditionFailed
from google.cloud import storage
from pyspark.sql import SparkSession, functions as F


SPARK_TYPES = {
    "STRING": "string",
    "TIMESTAMP": "timestamp",
    "NUMERIC": "decimal(38,9)",
    "INTEGER": "bigint",
}


def blob(client, uri):
    url = urlparse(uri)
    if url.scheme != "gs" or not url.netloc or not url.path.strip("/"):
        raise ValueError(f"URI GCS invalide : {uri}")
    return client.bucket(url.netloc).blob(url.path.lstrip("/"))


def rules_and_checks(columns):
    checks = []
    for field in columns:
        name = field["name"]
        column = F.col(name)
        if field.get("required"):
            checks.append((f"{name}.required", name, column.isNull(),
                           gx.expectations.ExpectColumnValuesToNotBeNull(column=name)))
        if "allowed" in field:
            allowed = field["allowed"]
            checks.append((f"{name}.allowed", name, column.isNotNull() & ~column.isin(allowed),
                           gx.expectations.ExpectColumnValuesToBeInSet(column=name, value_set=allowed)))
        if "min" in field or "max" in field:
            min_value = field.get("min")
            max_value = field.get("max")
            strict_max = field.get("strict_max", False)
            invalid = F.lit(False)
            if min_value is not None:
                invalid = invalid | (column < F.lit(Decimal(str(min_value))))
            if max_value is not None:
                upper = F.lit(Decimal(str(max_value)))
                invalid = invalid | (column >= upper if strict_max else column > upper)
            checks.append((f"{name}.range", name, invalid,
                           gx.expectations.ExpectColumnValuesToBeBetween(
                               column=name, min_value=min_value, max_value=max_value, strict_max=strict_max)))
    return checks


def validate_with_gx(accepted, checks, key):
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_spark(name="smartgrid")
    asset = source.add_dataframe_asset(name="batch_valide")
    definition = asset.add_batch_definition_whole_dataframe("batch")
    batch = definition.get_batch(batch_parameters={"dataframe": accepted})
    expectations = [expectation for _, _, _, expectation in checks]
    expectations.append(gx.expectations.ExpectCompoundColumnsToBeUnique(column_list=key))
    for expectation in expectations:
        if not batch.validate(expectation).success:
            raise RuntimeError(f"Great Expectations : {expectation.type} a échoué")


def prepare(spark, input_path, output_path, run_id, rules):
    fields = rules["columns"]
    names = [f["name"] for f in fields]
    key = rules["business_key"]
    raw = spark.read.option("header", True).option("mode", "FAILFAST").csv(str(input_path))
    if raw.columns != names:
        raise ValueError("En-tête CSV différent du contrat YAML")

    values = [F.when(F.length(F.trim(F.col(name))) > 0, F.trim(F.col(name))).alias(name) for name in names]
    values = raw.select(*values, F.to_json(F.struct(*names), {"ignoreNullFields": "false"}).alias("payload_text"))
    # Les noms de colonnes sont contrôlés par le contrat avant de les passer à try_cast.
    if any(not name.isascii() or not name.replace("_", "").isalnum() for name in names):
        raise ValueError("Nom de colonne invalide")
    casts = []
    cast_errors = []
    for field in fields:
        name, kind = field["name"], field["type"]
        value = F.expr(f"try_cast({name} AS {SPARK_TYPES[kind]})")
        casts.append((F.upper(value) if name == "country_code" else value).alias(name))
        if kind != "STRING":
            cast_errors.append(F.when(F.col(name).isNotNull() & value.isNull(), F.lit(name)))
    bad_field = F.coalesce(*cast_errors)
    normalized = values.select(*casts, "payload_text", bad_field.alias("cast_error")).cache()
    input_rows = normalized.count()
    normalized.withColumn("date", F.to_date("timestamp_utc")).write.mode("error").partitionBy("date").parquet(
        str(output_path / "normalized"))

    checks = rules_and_checks(fields)
    start = F.lit(rules["window_start"]).cast("timestamp")
    end = F.lit(rules["window_end"]).cast("timestamp")
    time = F.col("timestamp_utc")
    rule = F.coalesce(
        F.when(F.col("cast_error").isNotNull(), F.lit("invalid_type")),
        *[F.when(invalid, F.lit(code)) for code, _, invalid, _ in checks],
        F.when((time < start) | (time >= end), F.lit("batch_window")),
        F.when(time != F.date_trunc("hour", time), F.lit("timestamp_not_hour")),
    )
    classified = normalized.withColumn("rule_id", rule).cache()
    candidates = classified.where(F.col("rule_id").isNull()).select(*names).cache()
    distinct = candidates.dropDuplicates(names).cache()
    duplicate_rows = candidates.count() - distinct.count()
    conflicts = distinct.groupBy(*key).count().where("count > 1").select(*key)
    accepted = distinct.join(conflicts, key, "left_anti").select(*names).cache()
    accepted_rows = accepted.count()
    if accepted_rows:
        validate_with_gx(accepted, checks, key)

    failed = classified.where(F.col("rule_id").isNotNull()).select(
        "timestamp_utc", "country_code", "rule_id", "payload_text",
        F.coalesce("cast_error", F.split("rule_id", r"\.").getItem(0)).alias("field_name"),
    )
    conflict_rows = distinct.join(conflicts, key, "inner").select(
        "timestamp_utc", "country_code", F.lit("conflicting_business_key").alias("rule_id"),
        F.to_json(F.struct(*names), {"ignoreNullFields": "false"}).alias("payload_text"),
        F.lit("country_code,timestamp_utc").alias("field_name"),
    )
    rejects = failed.unionByName(conflict_rows).withColumn(
        "reject_id", F.sha2(F.concat_ws("|", F.lit(run_id), "rule_id", "payload_text"), 256)
    ).withColumn("reason", F.concat(F.lit("Échec du contrôle "), F.col("rule_id"))).cache()
    rejected_rows = rejects.count()
    if input_rows != accepted_rows + rejected_rows + duplicate_rows:
        raise RuntimeError("Les compteurs du lot ne correspondent pas")
    if accepted_rows:
        accepted.withColumn("date", F.to_date("timestamp_utc")).repartition("date").write.mode(
            "error").partitionBy("date").parquet(str(output_path / "accepted"))
    if rejected_rows:
        rejects.withColumn("date", F.to_date("timestamp_utc")).coalesce(1).write.mode(
            "error").partitionBy("date").json(str(output_path / "rejects"))
    return {
        "run_id": run_id,
        "rows_read": input_rows,
        "rows_accepted": accepted_rows,
        "rows_rejected": rejected_rows,
        "duplicate_rows": duplicate_rows,
        "rules_version": rules["version"],
    }


def upload_parts(client, output_path, output_uri):
    def upload(part):
        relative = part.relative_to(output_path).as_posix()
        blob(client, f"{output_uri}/{relative}").upload_from_filename(part, if_generation_match=0, timeout=60)

    with ThreadPoolExecutor(max_workers=8) as executor:
        for _ in executor.map(upload, output_path.rglob("part-*")):
            pass


def main():
    parser = argparse.ArgumentParser()
    for name in ("input", "rules", "output", "manifest", "run-id"):
        parser.add_argument(f"--{name}", required=True)
    args = parser.parse_args()
    storage_client = storage.Client()
    manifest = blob(storage_client, args.manifest)
    if manifest.exists(timeout=30):
        return
    execution = os.environ["CLOUD_RUN_EXECUTION"]
    output_uri = f"{args.output.rstrip('/')}/{execution}"
    rules = yaml.safe_load(blob(storage_client, args.rules).download_as_bytes())
    with TemporaryDirectory(prefix="smartgrid-history-") as directory:
        input_path = Path(directory) / "input.csv"
        output_path = Path(directory) / "outputs"
        blob(storage_client, args.input).download_to_filename(input_path, timeout=60)
        spark = (SparkSession.builder.master("local[2]").appName("smartgrid-load-history")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "8")
                 .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("WARN")
        try:
            report = prepare(spark, input_path, output_path, args.run_id, rules)
        finally:
            spark.stop()
        upload_parts(storage_client, output_path, output_uri)
    report.update(output_uri=output_uri, cloud_run_execution=execution)
    try:
        manifest.upload_from_string(json.dumps(report), content_type="application/json", if_generation_match=0)
    except PreconditionFailed:
        # Le premier essai complet fixe les fichiers que Composer peut charger.
        pass


if __name__ == "__main__":
    main()
