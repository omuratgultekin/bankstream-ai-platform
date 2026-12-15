import os
from s3_config import apply_s3a_options
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("bankstream-acceptance-verifier").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
hadoop = spark.sparkContext._jsc.hadoopConfiguration()
apply_s3a_options(hadoop)
hadoop.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

bronze_path = os.getenv("BANKSTREAM_BRONZE_PATH", "s3a://bankstream/bronze/transactions-v2/")
quarantine_path = os.getenv("BANKSTREAM_QUARANTINE_PATH", "s3a://bankstream/quarantine/malformed-v2")
df = spark.read.option("mergeSchema", "true").parquet(bronze_path)
rows = df.count()
unique = df.select("transaction_id").distinct().count()
bad_count = spark.read.json(quarantine_path.rstrip("/") + "/").count()
print(f"ACCEPTANCE_RESULT rows={rows} unique={unique} quarantined_records={bad_count}", flush=True)
spark.stop()
