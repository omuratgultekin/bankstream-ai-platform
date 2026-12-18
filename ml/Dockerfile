FROM python:3.12.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app/ml
WORKDIR /app
COPY ml/requirements.txt /app/ml/requirements.txt
RUN python -m pip install --no-cache-dir -r /app/ml/requirements.txt
COPY ml/bankstream_ml /app/ml/bankstream_ml
COPY ml/tests /app/ml/tests
RUN mkdir -p /mlflow /stream-state && chown -R 10001:10001 /mlflow /stream-state
USER 10001:10001
