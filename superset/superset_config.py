"""Local BankStream Superset configuration."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
ROW_LIMIT = 10000
SQLALCHEMY_TRACK_MODIFICATIONS = False

