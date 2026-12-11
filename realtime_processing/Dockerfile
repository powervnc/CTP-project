FROM python:3.13.17-slim

# uv binary from the official image
COPY --from=ghcr.io/astral-sh/uv:0.13.1 /uv /usr/local/bin/uv

WORKDIR /app

RUN apt-get update && apt-get install -y \
    libpq-dev \
    gcc \
    python3-dev \
    && rm -rf /var/lib/apt/lists/*

# Install dependencies first so this layer is cached until pyproject.toml / uv.lock change
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --no-dev

COPY db_connect.ini db_connect.py gtfs_helpers.py static_gtfs.py processor.py eta_prediction.py ./

# Run as an unprivileged user. It only needs to write Quix Streams' local state directory (./state);
# the code and .venv stay root-owned and read-only for it.
RUN useradd --create-home --uid 1000 app && mkdir state && chown app state
USER app

# Send Python output straight to `docker logs`
ENV PYTHONUNBUFFERED=1

# KAFKA_BOOTSTRAP_SERVERS must be set at run time, e.g. broker:19092 on the compose network
CMD ["uv", "run", "--no-sync", "processor.py"]
