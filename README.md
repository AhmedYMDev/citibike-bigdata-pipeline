# BikeFlow NYC

Pipeline Big Data batch et temps réel sur les données Citi Bike de New York.
Documents : [cahier des charges](docs/cahier_des_charges/cahier_des_charges.pdf), [plan de travail](docs/plan.md), [données](docs/description_donnees.md).

## Démarrer

```bash
docker compose up -d --build
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/jobs/smoke_test.py
```

La seconde commande vérifie que Spark communique avec Kafka, HDFS et Cassandra.
La carte en direct est sur http://localhost:8000 ; elle se remplit en une à deux minutes.

## Chaîne temps réel

```
API Citi Bike → Kafka → Spark Streaming → Cassandra → FastAPI → React + MapLibre
                              └→ HDFS /bikeflow/bronze/gbfs (Parquet, pour le modèle 2)
```

| Code | Rôle |
|---|---|
| `ingestion/gbfs_producer.py` | Collecte et envoi dans Kafka |
| `jobs/streaming/stream_status.py` | Kafka vers Cassandra et HDFS ; alertes des stations vides ou pleines depuis 15 min |
| `cassandra/schema.cql` | Les 12 tables |
| `jobs/streaming/build_snapshot_dataset.py` | Jeu de données du modèle 2 : état à t, réponse à t + 30 min, dans HDFS `/bikeflow/silver/snapshots_features` |
| `web/main.py`, `web/src/` | API et tableau de bord : carte, alertes et prédictions, analyses, Big Data |

| Service | Depuis le PC | Depuis un conteneur |
|---|---|---|
| Carte et API | http://localhost:8000 (API : `/docs`) | `web:8000` |
| HDFS | http://localhost:9870 | `hdfs://namenode:8020` |
| Spark | http://localhost:8080 | `spark://spark-master:7077` |
| Kafka | `localhost:9092` | `kafka:19092` |
| Cassandra | `localhost:9042` | `cassandra:9042` |

Suivre la collecte : `docker compose logs -f gbfs-producer`

## Tester

```bash
python3 ingestion/test_gbfs_producer.py
docker compose exec spark-master /opt/spark/bin/spark-submit --master 'local[1]' /opt/jobs/streaming/test_stream_status.py
docker compose exec spark-master /opt/spark/bin/spark-submit --master 'local[1]' /opt/jobs/streaming/test_build_snapshot_dataset.py
docker compose exec spark-master /opt/spark/bin/spark-submit --conf spark.cores.max=2 /opt/jobs/streaming/check_archive.py
docker compose exec web python test_main.py
```

`check_archive.py` compare l'archive HDFS à Kafka et compte les minutes manquantes.

Arrêter : `docker compose stop`. **Ne jamais lancer `docker compose down -v`** : `-v` efface HDFS, Cassandra et toute la collecte.
