FROM deltaio/delta-docker:4.4.0

USER root

# uv binary from the official image
COPY --from=ghcr.io/astral-sh/uv:0.13.1 /uv /usr/local/bin/uv

ENV PATH="/root/.local/bin:/home/NBuser/.local/bin:${PATH}"

# Preserve Delta/Spark configuration from the original startup script
ENV SPARK_VERSION=4.1
ENV DELTA_SPARK_VERSION=4.3.1
ENV DELTA_PACKAGE_VERSION=delta-spark_2.13:4.3.1
ENV MAVEN_PROXY_URL=https://repo1.maven.org/maven2/
ENV PYTHONUNBUFFERED=1

# Writable application and uv directories

RUN mkdir -p /opt/spark/work-dir/data \
    /home/NBuser/.cache/uv \
    /home/NBuser/.venv \
    && chown -R NBuser:NBuser /opt/spark/work-dir /home/NBuser

WORKDIR /opt/spark/work-dir

# Install dependencies first so this layer is cached until pyproject.toml / uv.lock change
COPY --chown=NBuser:NBuser pyproject.toml uv.lock ./
USER NBuser
ENV UV_CACHE_DIR=/home/NBuser/.cache/uv
ENV UV_PROJECT_ENVIRONMENT=/home/NBuser/.venv
RUN uv sync --no-dev
# this should be above, but that would require a big download for me

# Download Delta Lake's Java dependencies (.jar files from Maven Central) into the image's cache at build time.
# Otherwise, configure_spark_with_delta_pip() downlodas them on every Spark start
RUN uv run --no-sync python -c "import pyspark; from delta import configure_spark_with_delta_pip; configure_spark_with_delta_pip(pyspark.sql.SparkSession.builder).getOrCreate().stop()"

USER root
COPY --chown=NBuser:NBuser initial_data.txt fill_data.py ./

USER NBuser
ENTRYPOINT ["uv"]
CMD ["run", "--no-sync", "python", "fill_data.py"]


