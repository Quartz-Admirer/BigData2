#!/bin/bash
set -euo pipefail

source .venv/bin/activate

input_path="${1:-/input/data}"
streaming_jar="/usr/local/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.3.1.jar"
tmp_root="/tmp/indexer"
index_output="/indexer/index"
vocabulary_output="/indexer/vocabulary"
statistics_output="/indexer/statistics"

hdfs dfs -rm -r -f /indexer >/dev/null 2>&1 || true
hdfs dfs -rm -r -f "${tmp_root}" >/dev/null 2>&1 || true
hdfs dfs -mkdir -p /indexer "${tmp_root}"

hadoop jar "${streaming_jar}" \
    -D mapreduce.job.name="simple-search-index" \
    -D mapreduce.job.reduces=1 \
    -files /app/mapreduce/mapper1.py,/app/mapreduce/reducer1.py \
    -mapper "/app/.venv/bin/python mapper1.py" \
    -reducer "/app/.venv/bin/python reducer1.py" \
    -input "${input_path}" \
    -output "${index_output}"

hadoop jar "${streaming_jar}" \
    -D mapreduce.job.name="simple-search-vocabulary" \
    -D mapreduce.job.reduces=1 \
    -files /app/mapreduce/mapper2.py,/app/mapreduce/reducer2.py \
    -mapper "/app/.venv/bin/python mapper2.py" \
    -reducer "/app/.venv/bin/python reducer2.py" \
    -input "${index_output}" \
    -output "${vocabulary_output}"

hadoop jar "${streaming_jar}" \
    -D mapreduce.job.name="simple-search-statistics" \
    -D mapreduce.job.reduces=1 \
    -files /app/mapreduce/mapper3.py,/app/mapreduce/reducer3.py \
    -mapper "/app/.venv/bin/python mapper3.py" \
    -reducer "/app/.venv/bin/python reducer3.py" \
    -input "${input_path}" \
    -output "${statistics_output}"

hdfs dfs -ls /indexer
hdfs dfs -ls "${index_output}"
hdfs dfs -ls "${vocabulary_output}"
hdfs dfs -ls "${statistics_output}"
