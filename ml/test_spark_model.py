import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

try:
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import DoubleType, StructField, StructType
    from price_predictor import BASELINE, LIGHTGBM_FEATURES, LIGHTGBM_INPUT_COLUMNS, TARGET, lightgbm_features, predict_price
    from train_price import fit_spark
except ModuleNotFoundError as error:
    if error.name not in ("pyspark", "google", "google.api_core", "google.cloud"):
        raise
    SparkSession = None


@unittest.skipIf(SparkSession is None, "Spark et les clients Google Cloud sont requis")
class SparkModelTest(unittest.TestCase):
    def test_native_and_portable_predictions_match(self):
        spark = (SparkSession.builder.master("local[2]").appName("spark-model-test")
                 .config("spark.ui.enabled", "false").getOrCreate())
        try:
            payloads = []
            rows = []
            for index in range(40):
                payload = {"timestamp_utc": "2017-01-01T12:00:00Z", BASELINE: 50.0 + index}
                payload.update({name: float(index + offset) for offset, name in enumerate(LIGHTGBM_INPUT_COLUMNS[1:])})
                if index % 4 == 0:
                    payload["generation_mw"] = None
                values = lightgbm_features(payload["timestamp_utc"], [payload.get(name) for name in LIGHTGBM_INPUT_COLUMNS])
                payloads.append(payload)
                rows.append((payload[BASELINE], payload[BASELINE] + float(index % 7), *values))
            names = [f"feature_{index}" for index in range(len(LIGHTGBM_FEATURES))]
            schema = StructType([StructField(name, DoubleType()) for name in (BASELINE, TARGET, *names)])
            frame = spark.createDataFrame(rows, schema)
            with tempfile.TemporaryDirectory() as directory:
                missing = frame.withColumn(names[1], F.lit(None).cast("double"))
                with self.assertRaisesRegex(ValueError, "Variables sans valeur"):
                    fit_spark(missing, frame, names, Path(directory))
                with patch("train_price.BOOSTING_PARAMETERS", {"maxIter": 3, "maxDepth": 2, "seed": 17}):
                    model_json, native = fit_spark(frame, frame, names, Path(directory))
                native_prices = {row[BASELINE]: row[BASELINE] + row.prediction for row in native.collect()}
                model = json.loads(model_json)
                for payload in payloads:
                    self.assertAlmostEqual(predict_price(payload, model), native_prices[payload[BASELINE]], places=6)
                self.assertTrue((Path(directory) / "spark_model").exists())
        finally:
            spark.stop()


if __name__ == "__main__":
    unittest.main()
