FROM apache/airflow:2.10.3-python3.10 AS airflow

USER root

# ---- System deps (Spark/Java + Postgres + GDAL/GEOS/PROJ for drought-monitor + git for dbt) ----
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
  openjdk-17-jre-headless \
  gcc \
  python3-dev \
  libpq-dev \
  curl \
  procps \
  git \
  gdal-bin \
  libgdal-dev \
  libgeos-dev \
  libproj-dev \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

# Set JAVA_HOME - create symlink so path works on both arm64 and amd64
RUN JAVA_REAL=$(ls -d /usr/lib/jvm/java-17-openjdk-* 2>/dev/null | head -1) && \
    ln -sf "$JAVA_REAL" /usr/lib/jvm/java-17-openjdk-amd64
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# Pre-download Spark JARs for S3A / MinIO connectivity
RUN mkdir -p /opt/airflow/jars && \
  curl -L -o /opt/airflow/jars/hadoop-aws-3.3.4.jar \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar && \
  curl -L -o /opt/airflow/jars/aws-java-sdk-bundle-1.12.262.jar \
    https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar && \
  chown -R airflow:0 /opt/airflow/jars

# Install uv
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

USER airflow
WORKDIR /opt/airflow

# Create virtualenv and install dependencies
ENV PATH="/opt/airflow/.venv/bin:${PATH}"

COPY --chown=airflow:0 pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

# Copy DAGs and config into image (overridden by bind mounts in docker-compose)
COPY --chown=airflow:0 dags /opt/airflow/dags
COPY --chown=airflow:0 config /opt/airflow/config
