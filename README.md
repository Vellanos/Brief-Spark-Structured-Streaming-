# brief_spark_structured_streaming

## Organisation du projet

```
Brief-Spark-Structured-Streaming-/
├─ data/
│ ├─ checkpoints/ # états/offsets des jobs streaming
│ ├─ output/ # tables/outputs (Delta) écrits par les jobs
│ ├─ input/ # fichiers NDJSON en entrée (partie bronze)
│ └─ sensor_data/ # échantillons/données capteurs (synthetiques)
├─ kafka/
│ └─ docker-compose.yml # stack Kafka (zookeeper/kafka) pour les tests locaux
├─ src/
│ ├─ bronze_stream.py # lecture fichiers -> Bronze (Delta)
│ ├─ silver_from_kafka.py # lecture Kafka -> Silver (Delta)
│ └─ producer_iot.py # producteur Kafka de données IoT
├─ .gitignore
├─ .python-version
├─ README.md
├─ main.py
├─ pyproject.toml
└─ uv.lock
```

### Points clés
- **Exécution** : voir les commandes dans le README (création topic, lancement bronze/silver/producer).  
- **Kafka** : configuration via `kafka/docker-compose.yml`.  
- **Environnement** : gestion avec `pyproject.toml` et `uv.lock`.  
- **Données** : utilisez les sous-dossiers de `data/` listés ci-dessus.

## Commandes Environnement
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