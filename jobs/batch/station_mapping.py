"""Rôle    : référentiel des stations short_name (trajets) <-> station_id UUID (temps réel) (T09, EF-S5).
Entrées : /bikeflow/bronze/station_information/**/*.json.gz et /bikeflow/silver/trips
Sorties : /bikeflow/silver/stations (Parquet, une ligne par station GBFS)
Lancement : spark-submit /opt/jobs/batch/station_mapping.py
"""
import os

from pyspark.sql import SparkSession, Window, functions as F

BASE = os.getenv("BIKEFLOW_BASE", "hdfs://namenode:8020/bikeflow")
SCHEMA = """last_updated LONG, data STRUCT<stations: ARRAY<STRUCT<station_id: STRING,
short_name: STRING, name: STRING, lat: DOUBLE, lon: DOUBLE, capacity: INT, region_id: STRING>>>"""


def main():
    spark = SparkSession.builder.appName("station_mapping").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    latest = Window.partitionBy("station_id").orderBy(F.desc("last_updated"))
    stations = (spark.read.schema(SCHEMA).option("recursiveFileLookup", True)
                .json(f"{BASE}/bronze/station_information")
                .select("last_updated", F.explode("data.stations").alias("s"))
                .select("last_updated", "s.*")
                .withColumn("rank", F.row_number().over(latest))
                .filter("rank = 1").drop("rank", "last_updated").persist())
    stations.coalesce(1).write.mode("overwrite").parquet(f"{BASE}/silver/stations")

    trips = spark.read.parquet(f"{BASE}/silver/trips")
    used = trips.groupBy(F.col("start_station_id").alias("short_name")).count()
    known = stations.select("short_name").distinct().withColumn("found", F.lit(True))
    joined = used.join(known, "short_name", "left")
    r = joined.agg(F.count("*").alias("ids"), F.count("found").alias("ids_ok"),
                   F.sum("count").alias("trips"),
                   F.sum(F.when(F.col("found"), F.col("count")).otherwise(0)).alias("trips_ok")).first()
    duplicates = stations.groupBy("short_name").count().filter("count > 1").count()
    print(f"BILAN stations GBFS={stations.count()} short_name en double={duplicates}")
    print(f"BILAN identifiants des trajets={r['ids']} reliés={r['ids_ok']} "
          f"trajets reliés={100 * r['trips_ok'] / r['trips']:.2f} %", flush=True)
    print("Identifiants non reliés les plus fréquents :")
    joined.filter("found IS NULL").orderBy(F.desc("count")).show(10, False)
    spark.stop()


if __name__ == "__main__":
    main()
