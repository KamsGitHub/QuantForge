# syntax=docker/dockerfile:1.7
#
# One image for every Spark role (master, worker, history server, client/driver).
#
# Spark itself comes from the pinned PySpark wheel in uv.lock, so the JVM classes,
# the Python driver, and the Python executors are guaranteed to be the same build
# as the host development environment. Python 3.12 (Ubuntu 24.04) matches the host:
# PySpark refuses to run when driver and worker minor versions differ.

ARG UV_VERSION=0.13.10
FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

# eclipse-temurin:17-jre-noble, pinned by digest for reproducible builds.
FROM eclipse-temurin:17-jre-noble@sha256:ad806840ae514b83d3d8e3a00a5c1b7302fb0a6ae02bbbaf8a8bf1ffdf5367c6

ARG QF_UID=1000
ARG QF_GID=1000

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv procps tini \
 && rm -rf /var/lib/apt/lists/* \
 # Spark's Hadoop login module needs a passwd entry for the runtime uid. The base
 # image ships user "ubuntu" as 1000; replace it with a uid matching the host user so
 # that files written to the shared bind-mounted lakehouse are owned by that user.
 && (userdel -r ubuntu 2>/dev/null || true) \
 && groupadd --gid "${QF_GID}" quantforge \
 && useradd --uid "${QF_UID}" --gid "${QF_GID}" --create-home --shell /bin/bash quantforge

COPY --from=uv /uv /usr/local/bin/uv

ENV UV_PROJECT_ENVIRONMENT=/opt/venv \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /opt/quantforge

# 1) Third-party dependencies (cached layer; changes only when uv.lock changes).
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

# 2) Delta Lake jars resolved once at build time into $SPARK_HOME/jars.
COPY scripts/install_delta_jars.py scripts/install_delta_jars.py
RUN /opt/venv/bin/python scripts/install_delta_jars.py \
 && rm -rf /root/.ivy2 /root/.cache

# 3) The project itself (non-editable install). In docker-compose the source tree is
#    additionally mounted read-only and put first on PYTHONPATH for a fast edit loop.
COPY src ./src
RUN uv sync --frozen --no-dev --no-editable

ENV VIRTUAL_ENV=/opt/venv \
    PATH=/opt/venv/bin:/opt/venv/lib/python3.12/site-packages/pyspark/bin:${PATH} \
    SPARK_HOME=/opt/venv/lib/python3.12/site-packages/pyspark \
    SPARK_CONF_DIR=/opt/spark-conf \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    SPARK_NO_DAEMONIZE=true \
    PYTHONUNBUFFERED=1

COPY infrastructure/spark/conf /opt/spark-conf
COPY --chmod=0755 infrastructure/spark/entrypoint.sh /usr/local/bin/qf-entrypoint

USER quantforge
ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/qf-entrypoint"]
CMD ["client"]
