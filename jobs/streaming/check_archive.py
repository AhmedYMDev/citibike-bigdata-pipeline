"""Contrôle de l'archive GBFS : rien de perdu ni de doublé par rapport à Kafka, minutes manquantes.

Entrées : HDFS /bikeflow/bronze/gbfs, topic Kafka gbfs.station_status
Lancer  : docker compose exec spark-master /opt/spark/bin/spark-submit --conf spark.cores.max=2 /opt/jobs/streaming/check_archive.py
"""
from pyspark.sql import SparkSession, functions as F

from stream_status import BASE, STATUS, parse

spark = SparkSession.builder.appName("check_archive").config("spark.sql.session.timeZone", "UTC").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

archive = spark.read.parquet(f"{BASE}/bronze/gbfs").groupBy("last_updated").agg(F.count("*").alias("archive"))
kafka = parse(
    spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "gbfs.station_status").load(), STATUS,
).groupBy("last_updated").agg(F.count("*").alias("kafka"))
rows = archive.join(kafka, "last_updated", "full").orderBy("last_updated").collect()

# Les derniers instantanés de Kafka attendent le prochain fichier (toutes les 10 min).
end = max(r.last_updated for r in rows if r.archive)
bad = [r for r in rows if r.last_updated <= end and r.kafka and r.archive != r.kafka]
waiting = sum(r.last_updated > end for r in rows)
times = [r.last_updated for r in rows if r.archive]
missing = sum(round((b - a) / 60) - 1 for a, b in zip(times, times[1:]))
print(f"Instantanés archivés : {len(times)}, soit {len(times) / 1440:.2f} jour(s) ; en attente : {waiting}")
print(f"Minutes jamais collectées entre le premier et le dernier : {missing}")
print(f"Écarts entre Kafka et HDFS : {len(bad)} {bad[:5]}")
assert not bad, "archive différente de Kafka"
print("ARCHIVE OK")
