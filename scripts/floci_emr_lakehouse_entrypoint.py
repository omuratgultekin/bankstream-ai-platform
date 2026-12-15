"""EMR Serverless entry point for the project's Bronze -> Iceberg transform."""

from lakehouse.transform import run_batch


if __name__ == "__main__":
    run_batch()
