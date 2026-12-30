"""Rôle    : charger les tables gold dans Cassandra (T13).
Entrées : /bikeflow/gold/{daily_summary,top_routes,station_hourly_profile} et /bikeflow/silver/stations
Sorties : keyspace bikeflow, tables du même nom (réécriture sans doublon : mêmes clés).
Lancement :
    spark-submit --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
      --conf spark.jars.ivy=/tmp/ivy --conf spark.cassandra.connection.host=cassandra \
      /opt/jobs/batch/batch_to_cassandra.py
"""
import os

from pyspark.sql import SparkSession, functions as F

BASE = os.getenv("BIKEFLOW_BASE", "hdfs://namenode:8020/bikeflow")
DRY_RUN = os.getenv("DRY_RUN")  # pour les tests : prépare les données sans écrire


def main():
    spark = SparkSession.builder.appName("batch_to_cassandra").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    gold = lambda name: spark.read.parquet(f"{BASE}/gold/{name}")

    # Le temps réel identifie les stations par UUID : on remplace le short_name (T09)
    mapping = spark.read.parquet(f"{BASE}/silver/stations") \
        .select("short_name", F.col("station_id").alias("uuid")).filter("short_name IS NOT NULL")
    profile = (gold("station_hourly_profile")
               .join(F.broadcast(mapping), F.col("station_id") == F.col("short_name"))
               .select(F.col("uuid").alias("station_id"), "weekday", "hour",
                       "avg_departures", "avg_arrivals", "avg_net_flow"))
    tables = {
        "station_hourly_profile": profile,
        "daily_summary": gold("daily_summary").select(
            "year_month", "day", "trips", "member_share", "electric_share", "avg_duration_min"),
        "top_routes": gold("top_routes").select(
            "year_month", "rank", "start_station_name", "end_station_name", "trips"),
    }
    for name, df in tables.items():
        if DRY_RUN:
            print(f"BILAN {name} : {df.count()} lignes préparées {df.columns}", flush=True)
            continue
        options = {"keyspace": "bikeflow", "table": name}
        df.write.format("org.apache.spark.sql.cassandra").options(**options).mode("append").save()
        stored = spark.read.format("org.apache.spark.sql.cassandra").options(**options).load().count()
        print(f"BILAN {name} : envoyées={df.count()} dans Cassandra={stored}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
