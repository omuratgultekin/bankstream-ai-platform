"""Batch Bronze -> Silver -> Gold with quality gates and a selectable Iceberg catalog."""

import os
import re
from typing import Any

from lakehouse.s3_config import s3a_options
from pyspark.sql import DataFrame, SparkSession, functions as F

ICEBERG_VERSION = "1.8.1"
POSTGRES_DRIVER = "42.7.5"
HADOOP_AWS_VERSION = "3.3.4"


def validate_silver(df: DataFrame) -> dict[str, int]:
    """Return quality metrics; fail closed if any critical invariant is broken."""
    total = df.count()
    duplicate_ids = total - df.select("transaction_id").distinct().count()
    null_ids = df.where(F.col("transaction_id").isNull()).count()
    invalid_amounts = df.where(F.col("amount").isNull() | (F.col("amount") < 0)).count()
    missing_dimensions = df.where(
        F.col("event_time").isNull()
        | F.col("currency").isNull()
        | F.col("country").isNull()
        | F.col("merchant_category").isNull()
        | F.col("is_suspicious").isNull()
    ).count()
    metrics = {
        "bronze_rows": total,
        "duplicate_ids": duplicate_ids,
        "null_ids": null_ids,
        "invalid_amounts": invalid_amounts,
        "missing_dimensions": missing_dimensions,
    }
    failures = {key: value for key, value in metrics.items() if key != "bronze_rows" and value}
    if not total:
        failures["bronze_rows"] = 0
    if failures:
        raise ValueError(f"Silver data quality gate failed: {failures}")
    return metrics


def _replace_table(df: DataFrame, table_name: str) -> None:
    writer = df.writeTo(table_name).using("iceberg").tableProperty("format-version", "2")
    if df.sparkSession.catalog.tableExists(table_name):
        writer.overwrite(F.lit(True))
    else:
        writer.create()


def _iceberg_table_name(environment_key: str, default: str) -> str:
    """Read a safe, fully-qualified table name from configuration."""
    name = os.getenv(environment_key, default).strip()
    parts = name.split(".")
    if len(parts) != 3 or parts[0] != "iceberg" or any(
        not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", part) for part in parts[1:]
    ):
        raise ValueError(
            f"{environment_key} must be a three-part Iceberg identifier such as "
            "'iceberg.silver.transactions'"
        )
    return name


def run_batch() -> dict[str, Any]:
    """Read M1 Bronze Parquet, run quality gates, and refresh Iceberg Silver/Gold."""
    storage_mode = os.getenv("S3_AUTH_MODE", "minio").strip().lower()
    local_s3_modes = {"minio", "floci"}
    default_catalog = "glue" if storage_mode == "aws" else "jdbc"
    catalog_backend = os.getenv("ICEBERG_CATALOG_BACKEND", default_catalog).strip().lower()
    if catalog_backend not in {"jdbc", "glue"}:
        raise ValueError(
            f"Unsupported ICEBERG_CATALOG_BACKEND={catalog_backend!r}; expected 'jdbc' or 'glue'"
        )
    if catalog_backend == "glue" and storage_mode != "aws":
        raise ValueError("ICEBERG_CATALOG_BACKEND=glue requires S3_AUTH_MODE=aws")
    if storage_mode == "aws" and catalog_backend != "glue":
        raise ValueError("AWS batch mode currently requires ICEBERG_CATALOG_BACKEND=glue")

    s3_settings = s3a_options()
    endpoint = s3_settings.get("fs.s3a.endpoint")
    warehouse = os.getenv("BANKSTREAM_WAREHOUSE", "s3://bankstream/warehouse")
    silver_table = _iceberg_table_name(
        "BANKSTREAM_SILVER_TABLE", "iceberg.silver.transactions"
    )
    gold_table = _iceberg_table_name(
        "BANKSTREAM_GOLD_TABLE", "iceberg.gold.daily_transaction_summary"
    )
    builder = SparkSession.builder.appName("bankstream-m2-lakehouse-batch")
    if storage_mode in local_s3_modes:
        postgres_url = (
            f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:5432/"
            f"{os.getenv('POSTGRES_DB', 'bankstream')}"
        )
        builder = (
            builder.master("local[2]")
            .config("spark.jars.ivySettings", "/opt/bankstream/ivysettings.xml")
            .config(
                "spark.jars.packages",
                ",".join(
                    [
                        f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}",
                        f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",
                        f"org.postgresql:postgresql:{POSTGRES_DRIVER}",
                        f"org.apache.hadoop:hadoop-aws:{HADOOP_AWS_VERSION}",
                    ]
                ),
            )
        )
    elif storage_mode == "aws":
        # EMR Serverless supplies Spark context and release-matched Iceberg libraries.
        builder = builder.config(
            "spark.jars", "/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar"
        )
    else:
        raise ValueError(
            f"Unsupported S3_AUTH_MODE={storage_mode!r}; expected 'minio', 'floci', or 'aws'"
        )

    builder = (
        builder
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.iceberg.warehouse", warehouse)
        .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.shuffle.partitions", "2")
    )
    if storage_mode in local_s3_modes:
        builder = builder.config(
            "spark.sql.catalog.iceberg.client.region",
            os.getenv("FLOCI_S3_REGION") or os.getenv("AWS_REGION") or "us-east-1",
        )
    if catalog_backend == "jdbc":
        postgres_url = (
            f"jdbc:postgresql://{os.getenv('POSTGRES_HOST', 'postgres')}:5432/"
            f"{os.getenv('POSTGRES_DB', 'bankstream')}"
        )
        builder = (
            builder.config("spark.sql.catalog.iceberg.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
            .config("spark.sql.catalog.iceberg.uri", postgres_url)
            .config("spark.sql.catalog.iceberg.jdbc.user", os.getenv("POSTGRES_USER", "bankstream"))
            .config("spark.sql.catalog.iceberg.jdbc.password", os.environ["POSTGRES_PASSWORD"])
        )
    else:
        region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION", "us-east-1")
        builder = (
            builder.config(
                "spark.sql.catalog.iceberg.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog"
            )
            .config("spark.sql.catalog.iceberg.client.region", region)
            .config(
                "spark.hadoop.hive.metastore.client.factory.class",
                "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory",
            )
        )
    for key, value in s3_settings.items():
        builder = builder.config(f"spark.hadoop.{key}", value)
    if storage_mode in local_s3_modes:
        builder = (
            builder.config("spark.sql.catalog.iceberg.s3.endpoint", endpoint)
            .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
            .config("spark.sql.catalog.iceberg.s3.access-key-id", s3_settings["fs.s3a.access.key"])
            .config("spark.sql.catalog.iceberg.s3.secret-access-key", s3_settings["fs.s3a.secret.key"])
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        bronze = spark.read.option("mergeSchema", "true").parquet(
            os.getenv("BANKSTREAM_BRONZE_PATH", "s3a://bankstream/bronze/transactions-v2/")
        )
        canonical = bronze.select(
            F.col("transaction_id").cast("string"),
            F.col("event_time").cast("timestamp"),
            F.col("customer_id").cast("string"),
            F.col("amount").cast("double"),
            F.upper(F.col("currency").cast("string")).alias("currency"),
            F.lower(F.col("merchant_category").cast("string")).alias("merchant_category"),
            F.upper(F.col("country").cast("string")).alias("country"),
            F.col("scenario").cast("string"),
            F.col("is_suspicious").cast("boolean"),
            F.to_date("event_time").alias("event_date"),
        )
        bronze_rows = canonical.count()
        payload_columns = [
            "event_time",
            "customer_id",
            "amount",
            "currency",
            "merchant_category",
            "country",
            "scenario",
            "is_suspicious",
            "event_date",
        ]
        conflicting_ids = (
            canonical.where(F.col("transaction_id").isNotNull())
            .groupBy("transaction_id")
            .agg(F.countDistinct(F.struct(*payload_columns)).alias("payload_versions"))
            .where(F.col("payload_versions") > 1)
        )
        if conflicting_ids.limit(1).count():
            raise ValueError("Silver data quality gate failed: transaction_id has conflicting payloads")

        # Bronze stays append-only. Replayed Kafka events with the same ID and
        # identical payload collapse to one Silver row; conflicting payloads fail above.
        null_ids = canonical.where(F.col("transaction_id").isNull())
        canonical = (
            canonical.where(F.col("transaction_id").isNotNull())
            .dropDuplicates(["transaction_id"])
            .unionByName(null_ids)
        )
        metrics = validate_silver(canonical)
        metrics["bronze_duplicate_rows"] = bronze_rows - canonical.count()

        namespaces = {".".join(table.split(".")[:2]) for table in (silver_table, gold_table)}
        for namespace in sorted(namespaces):
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
        _replace_table(canonical, silver_table)

        gold = canonical.groupBy(
            "event_date", "currency", "country", "merchant_category"
        ).agg(
            F.count("*").alias("transaction_count"),
            F.sum("amount").alias("total_amount"),
            F.avg("amount").alias("average_amount"),
            F.sum(F.when(F.col("is_suspicious"), 1).otherwise(0)).alias("suspicious_count"),
            F.avg(F.col("is_suspicious").cast("double")).alias("suspicious_rate"),
        )
        _replace_table(gold, gold_table)
        result = {
            **metrics,
            "silver_rows": canonical.count(),
            "gold_rows": gold.count(),
            "silver_table": silver_table,
            "gold_table": gold_table,
        }
        print(f"M2_QUALITY_RESULT {result}", flush=True)
        return result
    finally:
        spark.stop()
