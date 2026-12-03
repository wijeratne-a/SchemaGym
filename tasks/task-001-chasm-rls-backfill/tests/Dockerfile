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
    && useradd --create-home --uid 10001 --shell /bin/bash sandbox_worker \
    && mkdir -p /app/pipelines /app/raw_events /logs/verifier /tests/fixtures \
    && chmod 700 /logs/verifier

COPY sem_engine.py golden_builder.py test_outputs.py test.sh /tests/
RUN chmod 755 /tests/test.sh \
    && chmod 700 /tests /logs/verifier \
    && chown -R root:root /tests /logs/verifier

WORKDIR /tests
USER root
