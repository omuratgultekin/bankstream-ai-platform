FROM apache/superset:6.1.0
USER root
RUN uv pip install --python /app/.venv/bin/python --no-cache --system "trino[sqlalchemy]==0.340.0"
COPY --chown=superset:superset superset/superset_config.py /app/pythonpath/superset_config.py
COPY --chown=superset:superset superset/bootstrap_dashboard.py /app/bankstream/bootstrap_dashboard.py
ENV SUPERSET_CONFIG_PATH=/app/pythonpath/superset_config.py
USER superset
