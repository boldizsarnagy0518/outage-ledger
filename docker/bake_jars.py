"""Build step: resolve the Delta jars once and copy them into Spark, so runs need no network."""

import pathlib
import shutil

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = SparkSession.builder.master("local[1]").config("spark.jars.ivy", "/tmp/ivy")
spark = configure_spark_with_delta_pip(builder).getOrCreate()
spark.stop()

target = pathlib.Path(pyspark.__file__).parent / "jars"
jars = list(pathlib.Path("/tmp/ivy").rglob("*.jar"))
wanted = {jar.name: jar for jar in jars if "delta" in jar.name or "antlr" in jar.name}
for name, jar in wanted.items():
    clean = name.split("_", 1)[1] if name.startswith("io.delta_") else name
    if not (target / clean).exists():
        shutil.copy(jar, target / clean)
print("copied:", sorted(wanted))
