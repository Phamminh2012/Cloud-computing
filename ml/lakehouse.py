"""PyIceberg catalog for laptop-side tools. REST catalog on the local S3 store (docker compose)."""
import os


def catalog():
    from pyiceberg.catalog import load_catalog

    return load_catalog("lakehouse", **{
        "type": "rest",
        "uri": os.environ.get("ICEBERG_REST_URI", "http://localhost:8181"),
        "warehouse": os.environ.get("ICEBERG_WAREHOUSE", "s3://lakehouse/warehouse"),
        "s3.endpoint": os.environ.get("S3_ENDPOINT_URL", "http://localhost:9000"),
        "s3.access-key-id": os.environ.get("AWS_ACCESS_KEY_ID", "local"),
        "s3.secret-access-key": os.environ.get("AWS_SECRET_ACCESS_KEY", "local"),
        "s3.region": os.environ.get("AWS_REGION", "us-east-1"),
        "s3.path-style-access": "true",
    })
