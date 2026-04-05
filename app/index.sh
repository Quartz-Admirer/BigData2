#!/bin/bash
set -euo pipefail

source .venv/bin/activate

input_path="${1:-/input/data}"

bash create_index.sh "${input_path}"
bash store_index.sh
