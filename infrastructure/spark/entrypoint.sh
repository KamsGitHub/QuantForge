#!/usr/bin/env bash
# Role dispatcher for the QuantForge Spark image. All daemons run in the foreground
# (no spark-daemon.sh) so that Docker owns their lifecycle and their logs.
set -euo pipefail

role="${1:-client}"
shift || true

case "${role}" in
  master)
    exec spark-class org.apache.spark.deploy.master.Master \
      --host "${SPARK_MASTER_HOST:-spark-master}" \
      --port "${SPARK_MASTER_PORT:-7077}" \
      --webui-port "${SPARK_MASTER_WEBUI_PORT:-8080}" "$@"
    ;;
  worker)
    exec spark-class org.apache.spark.deploy.worker.Worker \
      --cores "${SPARK_WORKER_CORES:-2}" \
      --memory "${SPARK_WORKER_MEMORY:-1g}" \
      --webui-port "${SPARK_WORKER_WEBUI_PORT:-8081}" \
      --work-dir "${SPARK_WORKER_DIR:-/tmp/spark-work}" \
      "${SPARK_MASTER_URL:-spark://spark-master:7077}" "$@"
    ;;
  history)
    mkdir -p "${SPARK_HISTORY_LOG_DIR:-/data/spark-events}"
    export SPARK_HISTORY_OPTS="-Dspark.history.fs.logDirectory=file://${SPARK_HISTORY_LOG_DIR:-/data/spark-events} ${SPARK_HISTORY_OPTS:-}"
    exec spark-class org.apache.spark.deploy.history.HistoryServer "$@"
    ;;
  client)
    # Client-mode driver: executors must be able to reach this container directly,
    # so advertise its IP on the compose network (container hostnames created by
    # `docker compose run` are not resolvable by other containers).
    QF_SPARK_DRIVER_HOST="${QF_SPARK_DRIVER_HOST:-$(hostname -i | awk '{print $1}')}"
    export QF_SPARK_DRIVER_HOST
    mkdir -p "${QF_DATA_ROOT:-/data}/spark-events"
    if [[ $# -eq 0 ]]; then
      exec bash
    fi
    exec "$@"
    ;;
  *)
    exec "${role}" "$@"
    ;;
esac
