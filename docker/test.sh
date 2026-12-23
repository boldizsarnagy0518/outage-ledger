#!/bin/sh
# Tests on a small Spark with settings for tiny tables. Arguments go to pytest.
# The settings are copied first: Spark puts this folder on the class path, and looking up every
# class on a mounted Windows folder is very slow.
conf="$(mktemp -d)"
cp docker/test-conf/* "$conf"/
export SPARK_CONF_DIR="$conf" LEDGER_MASTER="${LEDGER_MASTER:-local[2]}"
export LEDGER_PARTITIONS=2 LEDGER_DRIVER_MEMORY=1200m
exec python -m pytest -p no:cacheprovider "$@"
