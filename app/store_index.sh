#!/bin/bash
set -euo pipefail

source .venv/bin/activate

python store_index.py \
    --keyspace search_engine \
    --index-path /indexer/index \
    --vocabulary-path /indexer/vocabulary \
    --statistics-path /indexer/statistics
