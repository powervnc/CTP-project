FROM python:3.13.17-slim

# uv binary from the official image
COPY --from=ghcr.io/astral-sh/uv:0.13.1 /uv /usr/local/bin/uv

WORKDIR /app

# Install dependencies first so this layer is cached until pyproject.toml / uv.lock change
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-install-project --no-dev

COPY config.py console.py parsers.py stream.py kafka_sink.py ./

# Send Python output straight to `docker logs`
ENV PYTHONUNBUFFERED=1

CMD ["uv", "run", "--no-sync", "stream.py"]
