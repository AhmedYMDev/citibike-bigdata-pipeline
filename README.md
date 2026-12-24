# BikeFlow NYC

Pipeline Big Data batch et temps réel sur les données Citi Bike de New York.
Documents : [cahier des charges](docs/cahier_des_charges/cahier_des_charges.pdf), [plan de travail](docs/plan.md), [données](docs/description_donnees.md).

## Démarrer

```bash
docker compose up -d --build
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/jobs/smoke_test.py
```

Le second test vérifie que Spark communique avec Kafka, HDFS et Cassandra.

| Service | Depuis le PC | Depuis un conteneur |
|---|---|---|
| HDFS | http://localhost:9870 | `hdfs://namenode:8020` |
| Spark | http://localhost:8080 | `spark://spark-master:7077` |
| Kafka | `localhost:9092` | `kafka:19092` |
| Cassandra | `localhost:9042` | `cassandra:9042` |

Suivre la collecte : `docker compose logs -f gbfs-producer`

Arrêter : `docker compose stop`. **Ne jamais lancer `docker compose down -v`** : `-v` efface HDFS, Cassandra et toute la collecte.
