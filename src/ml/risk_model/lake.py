"""Iceberg catalog access for the training pipeline."""

import os

import boto3
from pyiceberg.catalog import load_catalog


def catalog():
    """Load the lakehouse catalog with botocore-resolved credentials, since pyarrow's S3 client ignores AWS_ENDPOINT_URL_STS."""
    credentials = boto3.Session().get_credentials().get_frozen_credentials()
    lake = load_catalog(
        "lake",
        type="rest",
        uri=os.environ["ICEBERG_REST_URI"],
        warehouse=os.environ["ICEBERG_WAREHOUSE"],
        credential=f"{os.environ['ICEBERG_CLIENT_ID']}:{os.environ['ICEBERG_CLIENT_SECRET']}",
        **{
            "oauth2-server-uri": os.environ["ICEBERG_OAUTH2_URI"],
            "scope": "PRINCIPAL_ROLE:ALL",
            "s3.endpoint": os.environ["S3_ENDPOINT"],
            "s3.region": os.environ.get("AWS_REGION", "us-east-1"),
            "s3.access-key-id": credentials.access_key,
            "s3.secret-access-key": credentials.secret_key,
            "s3.session-token": credentials.token,
            "s3.force-virtual-addressing": "false"
            if os.environ.get("S3_PATH_STYLE") == "true"
            else "true",
        },
    )
    lake._session.headers.pop("X-Iceberg-Access-Delegation", None)
    return lake
