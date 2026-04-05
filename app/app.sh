#!/bin/bash
set -euo pipefail

service ssh restart
bash start-services.sh

python3 -m venv .venv
source .venv/bin/activate
python -m pip install --no-cache-dir -r requirements.txt

bash prepare_data.sh
bash index.sh
bash search.sh "history of science"
bash search.sh "christmas carol"
bash search.sh "dogs and pets"
