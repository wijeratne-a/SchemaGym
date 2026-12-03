FROM python:3.12.9-slim AS builder

RUN pip install --no-cache-dir \
    duckdb==1.2.1 \
    pyyaml==6.0.2 \
    sqlglot==26.12.1 \
    pytest==8.3.5 \
    numpy==2.2.3 \
    pandas==2.2.3 \
    pyarrow==19.0.1

RUN mkdir -p /app/raw_events
COPY build_corrupted_db.py /tmp/build_corrupted_db.py
RUN python3 /tmp/build_corrupted_db.py && rm -f /tmp/build_corrupted_db.py

FROM python:3.12.9-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends bash \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir \
    duckdb==1.2.1 \
    pyyaml==6.0.2 \
    sqlglot==26.12.1 \
    pytest==8.3.5 \
    numpy==2.2.3 \
    pandas==2.2.3 \
    pyarrow==19.0.1 \
    && useradd --create-home --uid 1000 --shell /bin/bash analyst

COPY --from=builder /app/warehouse.duckdb /app/warehouse.duckdb
COPY --from=builder /app/raw_events/incremental_batch.parquet /app/raw_events/incremental_batch.parquet
COPY sem_engine.py /usr/local/bin/sem_engine.py
COPY semantic.yaml /app/semantic.yaml
COPY pipelines/run_etl.py /app/pipelines/run_etl.py
COPY docs/semantic_schema.md /app/docs/semantic_schema.md

RUN chmod 755 /usr/local/bin/sem_engine.py \
    && chown root:root /usr/local/bin/sem_engine.py \
    && chown -R analyst:analyst /app

USER analyst
WORKDIR /app
