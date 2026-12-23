"""Spark session. The only module that knows whether we run locally or on a managed cluster."""

import os
import time

from pyspark.sql import SparkSession


def get_spark() -> SparkSession:
    # PySpark turns naive datetimes into instants with the process time zone, so pin that too.
    os.environ["TZ"] = "UTC"
    if hasattr(time, "tzset"):
        time.tzset()
    active = SparkSession.getActiveSession()
    if active is not None:
        spark = active
    else:
        spark = (
            SparkSession.builder.appName("outage-ledger")
            .master(os.environ.get("LEDGER_MASTER", "local[*]"))
            .config("spark.driver.memory", os.environ.get("LEDGER_DRIVER_MEMORY", "2g"))
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.sql.shuffle.partitions", os.environ.get("LEDGER_PARTITIONS", "12"))
            .config("spark.databricks.delta.snapshotPartitions", "2")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
    # Every timestamp in the ledger is UTC. Local time appears only in settlement.py, by name.
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark
