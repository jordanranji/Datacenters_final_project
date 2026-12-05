# Image for one pipeline worker (consumes Kafka, updates Redis, saves finals to Postgres).
FROM python:3.13-slim
WORKDIR /app
RUN pip install --no-cache-dir "confluent-kafka>=2.6" "redis>=5" "psycopg2-binary>=2.9" "protobuf>=6.31.1,<7"
COPY proto/ proto/
COPY pbp_parsing.py db.py export_results.py worker.py ./
# -u: unbuffered output so `docker compose logs` shows prints immediately
CMD ["python", "-u", "worker.py"]
