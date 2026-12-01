import os
from uuid import uuid4

import pytest


@pytest.fixture(scope="session")
def redis_address():
    from testcontainers.redis import RedisContainer

    with RedisContainer("redis:7.2.16") as redis:
        yield f"{redis.get_container_host_ip()}:{redis.get_exposed_port(6379)}"


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    from fraud_feast.spark_jars import manifest

    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    os.environ["PYSPARK_PYTHON"] = os.sys.executable
    session = (
        SparkSession.builder.master("local[2]")
        .appName("feast-ci")
        .config(
            "spark.jars.packages",
            f"org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:{manifest()['versions']['iceberg']}",
        )
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", str(warehouse))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
    yield session
    session.stop()


@pytest.fixture
def journal(spark):
    from fraud_feast.contract import VIEW_FIELDS
    from fraud_feast.repo import KEYS, TABLES

    def write(scope, rows):
        fields = VIEW_FIELDS[scope]
        columns = ["integration_id", KEYS[scope], "event_timestamp", "revision", *fields]

        def column_type(name):
            if name == "event_timestamp":
                return "timestamp"
            if name.startswith("decline_rate_"):
                return "double"
            return "long" if name == "revision" or name in fields else "string"

        schema = ", ".join(f"{name} {column_type(name)}" for name in columns)
        values = [tuple(row.get(name) for name in columns) for row in rows]
        spark.createDataFrame(values, schema).writeTo(f"lake.{TABLES[scope]}").using(
            "iceberg"
        ).createOrReplace()

    return write


@pytest.fixture
def feature_store(tmp_path, redis_address, monkeypatch):
    from feast import FeatureStore
    from feast.repo_config import RepoConfig

    from fraud_feast.repo import definitions

    configuration = RepoConfig(
        project=f"ci_{uuid4().hex}",
        provider="local",
        registry=str(tmp_path / "registry.pb"),
        entity_key_serialization_version=3,
        online_store={
            "type": "redis",
            "connection_string": redis_address,
            "key_ttl_seconds": 2764800,
        },
        offline_store={"type": "spark", "spark_conf": {"spark.sql.session.timeZone": "UTC"}},
        materialization={"pull_latest_features": True},
    )
    store = FeatureStore(config=configuration)
    store.apply(definitions())
    return store
