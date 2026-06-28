import json
import os
from pathlib import Path

from pyspark.sql import SparkSession


BASE_DIR = Path(__file__).resolve().parent
RAW_DATA_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DATA_DIR = BASE_DIR / "data" / "processed"
REPORTS_DIR = BASE_DIR / "reports"


def create_spark_session(app_name):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )


def raw_csv_path(file_name):
    path = RAW_DATA_DIR / file_name
    if not path.exists():
        raise FileNotFoundError(
            f"Brak pliku {path}. Uruchom najpierw: uv run python download_data.py"
        )
    return path


def read_csv(spark, file_name):
    return (
        spark.read.option("header", "true")
        .option("inferSchema", "true")
        .csv(str(raw_csv_path(file_name)))
    )


def write_json(path, data):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")


def collect_rows(df, limit):
    return [row.asDict(recursive=True) for row in df.limit(limit).collect()]
