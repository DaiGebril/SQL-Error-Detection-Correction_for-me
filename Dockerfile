# Image for the Kafka services (validator). Owner: member 2.
FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir "confluent-kafka>=2.4" "jsonschema>=4.21" "prometheus-client>=0.20"
COPY schemas ./schemas
COPY infra ./infra
COPY src ./src
ENV PYTHONPATH=/app/src PYTHONUNBUFFERED=1
