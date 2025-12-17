# brief_spark_structured_streaming

## Après récupération du projet

```
uv venv .venv
source .venv/bin/activate
uv sync
```
## Commandes utiles
### Partie 1
Script partie 1
```
uv run python ./src/bronze_stream.py
```

### Partie 2

Docker
```
cd kafka
docker compose up -d
```
Création du topic
```
docker compose exec kafka kafka-topics \
--bootstrap-server kafka:29092 \
--create \
--topic iot_smartech \
--partitions 3 \
--replication-factor 1
```
Vérification du topic
```
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:29092 --list
```
Script partie 2
```
cd ../
uv run python src/silver_from_kafka.py # Dans un premier terminal
uv run python src/producer_iot.py # Dans un second terminal
```