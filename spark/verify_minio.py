import os
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("bankstream-acceptance-verifier").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
hadoop = spark.sparkContext._jsc.hadoopConfiguration()
hadoop.set("fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://minio:9000"))
hadoop.set("fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "bankstream"))
hadoop.set("fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", "local_minio_password"))
hadoop.set("fs.s3a.path.style.access", "true")
hadoop.set("fs.s3a.connection.ssl.enabled", "false")
hadoop.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
hadoop.set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

bronze_path = os.getenv("BANKSTREAM_BRONZE_PATH", "s3a://bankstream/bronze/transactions-v2/")
quarantine_path = os.getenv("BANKSTREAM_QUARANTINE_PATH", "s3a://bankstream/quarantine/malformed-v2")
df = spark.read.option("mergeSchema", "true").parquet(bronze_path)
rows = df.count()
unique = df.select("transaction_id").distinct().count()
bad_count = spark.read.json(quarantine_path.rstrip("/") + "/").count()
print(f"ACCEPTANCE_RESULT rows={rows} unique={unique} quarantined_records={bad_count}", flush=True)
spark.stop()
