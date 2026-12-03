# HireStream's Airflow image (SPEC §15, ADR-0044): the official Airflow image, a Java 17 runtime
# for Spark, and hirestream with its pinned pyspark in a virtualenv of its own, so neither
# Airflow's constraints nor the project's lock bends the other. Build from the repository root:
# `make airflow-build`.

# Airflow pins its packages with constraints (pyarrow 25.0.1 in 3.4.0); hirestream needs others.
ARG AIRFLOW_IMAGE=apache/airflow:3.4.0-python3.11
# An exact Temurin release by tag and digest: `17-jre` would move with every patch. Only the JRE is
# copied, and it needs nothing but libc.
ARG TEMURIN_IMAGE=eclipse-temurin:17.0.21.1_2-jre-noble@sha256:b24150f4c4a11f4a8b3cc934f3da3b1b9c575982f3c6fa40eae945ca51bdcf62
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.13.9@sha256:d3b601f0c7b118bc1753febf7c41cc80981df678445e0254284eecf84db79a7d

FROM ${TEMURIN_IMAGE} AS jre
FROM ${UV_IMAGE} AS uv

# hirestream's virtualenv, built on the Airflow image's own Python 3.11 from uv.lock: the runtime
# dependencies and the spark group (pyspark==4.1.1), no dev tools.
FROM ${AIRFLOW_IMAGE} AS venv
USER root
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/hirestream/venv \
    UV_PYTHON=/usr/python/bin/python3.11 \
    UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_NO_CACHE=1
WORKDIR /build
COPY pyproject.toml uv.lock ./
# The dependencies first, so a change to the code doesn't install them again.
RUN uv sync --locked --no-default-groups --group spark --no-install-project
COPY README.md LICENSE ./
COPY src ./src
# The project itself, built as a wheel and installed into the virtualenv: no link back to /build.
RUN uv sync --locked --no-default-groups --group spark --no-editable

FROM ${AIRFLOW_IMAGE}
USER root
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
COPY --from=venv /opt/hirestream/venv /opt/hirestream/venv
# What the package reads beside itself and from its working directory (hirestream.resources).
COPY contracts /opt/hirestream/contracts
COPY sql /opt/hirestream/sql
COPY config /opt/hirestream/config
COPY airflow/dags /opt/airflow/dags
COPY airflow/tests /opt/hirestream/airflow-tests
# Tasks run in /opt/hirestream, where Spark may create spark-warehouse/; the lake is mounted at
# data/lake. Group 0 may write, as the Airflow image expects for any user id.
RUN ln -s /opt/hirestream/venv/bin/hirestream /usr/local/bin/hirestream \
    && mkdir -p /opt/hirestream/data/lake \
    && chown airflow:0 /opt/hirestream /opt/hirestream/data /opt/hirestream/data/lake \
    && chmod g+rwx /opt/hirestream /opt/hirestream/data /opt/hirestream/data/lake
ENV JAVA_HOME=/opt/java/openjdk \
    HIRESTREAM_HOME=/opt/hirestream \
    HIRESTREAM_LAKE_ROOT=/opt/hirestream/data/lake
USER airflow
