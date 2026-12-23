FROM python:3.13-slim

# pg_dump / pg_restore 17 for the restore drill (Debian trixie ships PostgreSQL 17)
RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-client \
 && rm -rf /var/lib/apt/lists/*

RUN useradd --create-home --uid 10001 meter
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[dev]"
COPY tests ./tests

RUN mkdir -p /lake /backups && chown meter:meter /lake /backups
USER meter
ENV PYTHONUNBUFFERED=1
CMD ["meterctl", "--help"]
