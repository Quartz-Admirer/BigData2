#!/bin/bash
set -euo pipefail

source .venv/bin/activate

export PYSPARK_DRIVER_PYTHON="$(pwd)/.venv/bin/python"
export PYSPARK_PYTHON=/app/.venv/bin/python

query="${*:-}"
if [ -z "${query}" ]; then
    echo "Usage: bash search.sh <query>"
    exit 1
fi

spark-submit \
    --master yarn \
    --deploy-mode client \
    --conf spark.yarn.jars=local:///usr/local/spark/jars/* \
    --conf spark.io.compression.codec=lz4 \
    --conf spark.shuffle.mapStatus.compression.codec=lz4 \
    --conf spark.pyspark.python=/app/.venv/bin/python \
    --conf spark.executorEnv.PYSPARK_PYTHON=/app/.venv/bin/python \
    query.py "$@"
