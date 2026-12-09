# Image for the ship-notification component, load clients and acceptance driver.
# Build context is the repository/workspace root (see docker-compose.yml):
#   docker build -f deploy/Dockerfile -t shipnotify-app:latest .
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app

# Psycopg 3 with the bundled libpq (binary wheel) — the component is purely
# synchronous and only depends on the stable psycopg API.
RUN pip install --no-cache-dir 'psycopg[binary]>=3.2,<4'

WORKDIR /app

COPY shipnotify /app/shipnotify
COPY deploy/load_client.py /app/deploy/load_client.py
COPY deploy/run_acceptance.py /app/deploy/run_acceptance.py

ENTRYPOINT ["python"]
CMD ["-m", "shipnotify.cli", "--help"]
