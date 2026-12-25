from unittest.mock import patch

import pytest
from botocore.exceptions import ClientError

from lakehouse.bronze_ready import bronze_ready


@patch("lakehouse.bronze_ready.boto3.client")
def test_waits_for_committed_parquet(client, monkeypatch):
    monkeypatch.setenv("S3_AUTH_MODE", "minio")
    monkeypatch.setenv("BANKSTREAM_BRONZE_PATH", "s3a://bankstream/bronze/test/")
    paginator = client.return_value.get_paginator.return_value
    paginator.paginate.return_value = [
        {"Contents": [{"Key": "bronze/test/batch_id=0/_SUCCESS"}]},
        {"Contents": [{"Key": "bronze/test/batch_id=0/date/part.parquet"}]},
    ]
    assert bronze_ready()
    paginator.paginate.assert_called_once_with(
        Bucket="bankstream", Prefix="bronze/test/", PaginationConfig={"PageSize": 1000}
    )
    paginator.paginate.return_value = [{"Contents": [
        {"Key": "bronze/test/batch_id=0/date/part.parquet"},
        {"Key": "bronze/test/batch_id=1/_SUCCESS"},
        {"Key": "bronze/test/batch_id=1/_temporary/part.parquet"},
    ]}]
    assert not bronze_ready()


@patch("lakehouse.bronze_ready.boto3.client")
def test_access_errors_are_reported(client, monkeypatch):
    monkeypatch.setenv("S3_AUTH_MODE", "minio")
    client.return_value.get_paginator.return_value.paginate.side_effect = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "denied"}}, "ListObjectsV2"
    )
    with pytest.raises(ClientError):
        bronze_ready()
