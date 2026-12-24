"""T02 — Vérifie que Spark lit Kafka, écrit et relit HDFS et Cassandra.

Lancer : docker compose exec spark-master /opt/spark/bin/spark-submit /opt/jobs/smoke_test.py
"""
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("smoke_test")
    .config("spark.sql.catalog.cass", "com.datastax.spark.connector.datasource.CassandraCatalog")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

kafka = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:19092")
    .option("subscribe", "gbfs.station_status")
    .load()
)
n = kafka.count()
assert n > 0, "Kafka : aucun message"
print("Kafka     OK :", n, "messages")

path = "/tmp/smoke_test"
kafka.selectExpr("CAST(key AS STRING) station_id", "timestamp").write.mode("overwrite").parquet(path)
assert spark.read.parquet(path).count() >= n
print("HDFS      OK : Parquet écrit et relu")

spark.sql("CREATE DATABASE IF NOT EXISTS cass.smoke_test WITH DBPROPERTIES (class='SimpleStrategy', replication_factor='1')")
spark.sql("CREATE TABLE IF NOT EXISTS cass.smoke_test.t (id INT, v STRING) USING cassandra PARTITIONED BY (id)")
spark.sql("INSERT INTO cass.smoke_test.t SELECT 1 AS id, 'bonjour' AS v")
assert spark.table("cass.smoke_test.t").first()["v"] == "bonjour"
spark.sql("DROP TABLE cass.smoke_test.t")
spark.sql("DROP DATABASE cass.smoke_test")
print("Cassandra OK : table écrite, relue et supprimée")
