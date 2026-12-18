#!/usr/bin/env bash
# Execute a notebook inside the spark container, saving outputs in place.
# Usage: ./run_nb.sh 01_prepare_data [driver_memory, default 8g]
set -euo pipefail
cd "$(dirname "$0")"
docker compose exec -T -e SPARK_DRIVER_MEMORY="${2:-8g}" spark bash -c \
  'export PYTHONPATH=$SPARK_HOME/python:$(ls $SPARK_HOME/python/lib/py4j-*.zip); cd /home/jovyan/work &&
   jupyter nbconvert --to notebook --execute --inplace --ExecutePreprocessor.timeout=-1 '"$1"'.ipynb'
