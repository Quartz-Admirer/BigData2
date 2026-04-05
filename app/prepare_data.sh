#!/bin/bash
set -euo pipefail

source .venv/bin/activate

export PYSPARK_DRIVER_PYTHON="$(which python)"
unset PYSPARK_PYTHON

find_parquet() {
    find . -maxdepth 3 -type f -name "*.parquet" | sort | head -n 1
}

parquet_path="$(find_parquet)"
if [ -z "${parquet_path}" ]; then
    echo "Parquet file was not found in /app"
    exit 1
fi
parquet_path="$(realpath "${parquet_path}")"
spark_parquet_path="file://${parquet_path}"
local_spark_submit=(spark-submit --master local[*] --driver-memory 32g --conf spark.executor.memory=32g)

prepared_dir="/tmp/search-documents"
rm -rf "${prepared_dir}"
"${local_spark_submit[@]}" prepare_data.py documents --parquet-path "${spark_parquet_path}" --output-dir "${prepared_dir}" --limit 1000

document_count="$(find "${prepared_dir}" -maxdepth 1 -type f -name "*.txt" | wc -l | tr -d ' ')"
if [ "${document_count}" -lt 1000 ]; then
    echo "Prepared fewer than 1000 documents"
    exit 1
fi

hdfs dfs -rm -r -f /source >/dev/null 2>&1 || true
hdfs dfs -rm -r -f /data >/dev/null 2>&1 || true
hdfs dfs -rm -r -f /input/data >/dev/null 2>&1 || true
hdfs dfs -mkdir -p /source /data /input
hdfs dfs -put -f "${parquet_path}" /source/a.parquet

hdfs dfs -mkdir -p /data
hdfs dfs -put "${prepared_dir}"/* /data/

"${local_spark_submit[@]}" prepare_data.py \
    input \
    --input-path "hdfs:///data" \
    --output-path "hdfs:///input/data" \
    --parquet-path "${spark_parquet_path}"

hdfs dfs -ls /data
hdfs dfs -ls /input/data
