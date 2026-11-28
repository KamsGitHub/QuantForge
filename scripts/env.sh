# shellcheck shell=bash
# Source this file to put the project-local toolchain on PATH:  source scripts/env.sh
_QF_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME="${_QF_ROOT}/.tools/jre"
export PATH="${_QF_ROOT}/.tools/bin:${JAVA_HOME}/bin:${_QF_ROOT}/.venv/bin:${PATH}"
# Driver and executors must use the same interpreter in local mode.
export PYSPARK_PYTHON="${_QF_ROOT}/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_PYTHON}"
unset _QF_ROOT
