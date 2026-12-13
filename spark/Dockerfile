FROM apache/spark:3.5.5-python3
USER root
RUN pip install --no-cache-dir boto3==1.36.26
WORKDIR /app
COPY spark/ /app/spark/
