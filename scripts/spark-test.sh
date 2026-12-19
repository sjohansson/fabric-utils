#!/usr/bin/env bash
# Run pytest inside WSL with Spark 4.1 + JDK 21. Usage: scripts/spark-test.sh [pytest args]
# Runs are serialised with flock: two local Spark sessions in this repo share the Derby
# metastore and warehouse directories and hang, so a second caller waits for the first.
export JAVA_HOME="$HOME/jdk21"
export PATH="$HOME/jdk21/bin:$HOME/fu-venv/bin:$PATH"
export PYTHONDONTWRITEBYTECODE=1
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
exec flock "${FU_SPARK_LOCK:-/tmp/fabric-utils-spark.lock}" "$HOME/fu-venv/bin/python" -m pytest "$@"
