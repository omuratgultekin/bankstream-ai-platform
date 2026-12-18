import os
import time
from kafka_config import kafka_source_options
from s3_config import apply_s3a_options
from pyspark.sql import SparkSession, functions as F, types as T

schema = T.StructType([
    T.StructField("schema_version", T.IntegerType()), T.StructField("transaction_id", T.StringType()),
    T.StructField("event_time", T.TimestampType()), T.StructField("customer_id", T.StringType()),
    T.StructField("amount", T.DoubleType()), T.StructField("currency", T.StringType()),
    T.StructField("merchant_category", T.StringType()), T.StructField("country", T.StringType()),
    T.StructField("scenario", T.StringType()), T.StructField("is_suspicious", T.BooleanType()),
])
spark = SparkSession.builder.appName("bankstream-kafka-to-minio").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
hadoop = spark.sparkContext._jsc.hadoopConfiguration()
apply_s3a_options(hadoop)
hadoop.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    .option("subscribe", os.getenv("KAFKA_TOPIC", "transactions"))
    .option("startingOffsets", "earliest")
    .options(**kafka_source_options())
    .load()
)
parsed = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"), F.col("value").cast("string").alias("raw"))
valid = parsed.where(F.col("e.transaction_id").isNotNull() & F.col("e.event_time").isNotNull() & (F.col("e.amount") >= 0)).select("e.*").dropDuplicates(["transaction_id"])
invalid = parsed.where(F.col("e.transaction_id").isNull() | F.col("e.event_time").isNull() | (F.col("e.amount") < 0)).select("raw")
bronze_path = os.getenv("BANKSTREAM_BRONZE_PATH", "s3a://bankstream/bronze/transactions-v2/")
quarantine_path = os.getenv("BANKSTREAM_QUARANTINE_PATH", "s3a://bankstream/quarantine/malformed-v2")
checkpoint_root = os.getenv("BANKSTREAM_STREAM_CHECKPOINT", "s3a://bankstream/checkpoints/transactions-v2")

def write_valid(batch, batch_id):
    if batch.isEmpty(): return
    before_write_delay = float(os.getenv("BANKSTREAM_TEST_BATCH_DELAY_BEFORE_WRITE_SECONDS", "0"))
    if before_write_delay > 0 and batch_id == 0:
        print(f"BANKSTREAM_TEST_BATCH_PRE_WRITE_PAUSE batch_id={batch_id} seconds={before_write_delay}", flush=True)
        time.sleep(before_write_delay)
    # Bound output files per date for the local object store. The upstream
    # state-store partition count remains unchanged for checkpoint compatibility.
    (batch.withColumn("_ingest_batch_id", F.lit(batch_id)).repartition(2, "event_date")
     .write.mode("overwrite").partitionBy("event_date").parquet(f"{bronze_path.rstrip('/')}/batch_id={batch_id}"))
    after_write_delay = float(os.getenv("BANKSTREAM_TEST_BATCH_DELAY_AFTER_WRITE_SECONDS", "0"))
    if after_write_delay > 0 and batch_id == 0:
        print(f"BANKSTREAM_TEST_BATCH_POST_WRITE_PAUSE batch_id={batch_id} seconds={after_write_delay}", flush=True)
        time.sleep(after_write_delay)

def add_event_date(df): return df.withColumn("event_date", F.to_date("event_time"))
valid_writer = add_event_date(valid).writeStream.foreachBatch(write_valid).option("checkpointLocation", f"{checkpoint_root.rstrip('/')}/valid")
def write_invalid(batch, batch_id):
    if not batch.isEmpty(): batch.write.mode("append").json(quarantine_path)
invalid_writer = invalid.writeStream.foreachBatch(write_invalid).option("checkpointLocation", f"{checkpoint_root.rstrip('/')}/quarantine")

if os.getenv("BANKSTREAM_STREAMING_TRIGGER") == "available-now":
    valid_query = valid_writer.trigger(availableNow=True).start()
    invalid_query = invalid_writer.trigger(availableNow=True).start()
    valid_query.awaitTermination()
    invalid_query.awaitTermination()
else:
    valid_query = valid_writer.start()
    invalid_query = invalid_writer.start()
    spark.streams.awaitAnyTermination()
