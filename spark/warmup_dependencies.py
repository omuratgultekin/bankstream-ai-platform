from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("bankstream-dependency-warmup").getOrCreate()
spark.stop()
