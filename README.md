# brief_spark_structured_streaming

uv venv .venv
source .venv/bin/activate
uv sync
uv run python ./src/bronze_stream.py

cd kafka
docker compose up -d

docker compose exec kafka kafka-topics \
--bootstrap-server kafka:29092 \
--create \
--topic iot_smartech \
--partitions 3 \
--replication-factor 1

docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 --list

cd ../

uv run python src/silver_from_kafka.py
uv run python src/producer_iot.py