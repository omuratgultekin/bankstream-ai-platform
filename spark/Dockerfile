FROM apache/spark:3.5.5-python3
USER root
RUN pip install --no-cache-dir boto3==1.36.26
WORKDIR /app
COPY spark/ /app/spark/
COPY lakehouse/s3_config.py /app/spark/s3_config.py
RUN /opt/spark/bin/spark-submit \
    --conf spark.jars.ivySettings=/app/spark/ivysettings.xml \
    --conf spark.jars.ivy=/opt/spark/.ivy2 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4 \
    /app/spark/warmup_dependencies.py
RUN chown -R 185:185 /opt/spark/.ivy2
USER 185
