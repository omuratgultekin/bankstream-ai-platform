"""Seed a disposable Bronze Parquet dataset inside the Floci EMR runner."""

import sys

from pyspark.sql import SparkSession, functions as F, types as T


def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit("usage: floci_emr_seed_bronze.py <events.json> <bronze-path>")
    input_path, bronze_path = sys.argv[1:]
    schema = T.StructType([
        T.StructField("schema_version", T.IntegerType()),
        T.StructField("transaction_id", T.StringType()),
        T.StructField("event_time", T.TimestampType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("amount", T.DoubleType()),
        T.StructField("currency", T.StringType()),
        T.StructField("merchant_category", T.StringType()),
        T.StructField("country", T.StringType()),
        T.StructField("scenario", T.StringType()),
        T.StructField("is_suspicious", T.BooleanType()),
    ])
    spark = SparkSession.builder.appName("bankstream-floci-emr-seed-bronze").getOrCreate()
    try:
        events = spark.read.schema(schema).json(input_path)
        rows = events.count()
        (events.withColumn("event_date", F.to_date("event_time"))
         .withColumn("_ingest_batch_id", F.lit(0))
         .write.mode("overwrite").partitionBy("event_date").parquet(bronze_path))
        print(f"FLOCI_EMR_SEED_RESULT rows={rows}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
