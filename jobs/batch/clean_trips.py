"""Rôle    : nettoyer les trajets, bronze → silver (T07, T08 ; EF-S1 à EF-S4).
Entrées : /bikeflow/bronze/trips/year=AAAA/month=MM/*.csv
Sorties : /bikeflow/silver/trips (Parquet, partitions year/month)
          /bikeflow/silver/quality (lignes par motif de rejet et par mois)
Lancement (depuis la racine du dépôt) :
    docker compose -f docker-compose.zenbook.yml exec spark-master /opt/spark/bin/spark-submit \\
        --master spark://spark-master:7077 --executor-memory 4g \\
        /opt/jobs/batch/clean_trips.py [202401 ...]
Les doublons de ride_id sont recherchés à l'intérieur de chaque mois.
"""
import os
import sys

from pyspark.sql import SparkSession, Window, functions as F

BASE = os.getenv("BIKEFLOW_BASE", "hdfs://namenode:8020/bikeflow")
MONTHS = [f"{y}{m:02d}" for y in (2024, 2025, 2026) for m in range(1, 13)
          if (y, m) != (2026, 12)]
SCHEMA = """ride_id STRING, rideable_type STRING, started_at TIMESTAMP, ended_at TIMESTAMP,
start_station_name STRING, start_station_id STRING, end_station_name STRING,
end_station_id STRING, start_lat DOUBLE, start_lng DOUBLE, end_lat DOUBLE,
end_lng DOUBLE, member_casual STRING"""
HOLIDAYS = [f"{year}-{day}" for year, days in {
    2024: "01-01 01-15 02-19 05-27 06-19 07-04 09-02 10-14 11-11 11-28 12-25",
    2025: "01-01 01-20 02-17 05-26 06-19 07-04 09-01 10-13 11-11 11-27 12-25",
    2026: "01-01 01-19 02-16 05-25 06-19 07-03 09-07 10-12 11-11 11-26 12-25",
}.items() for day in days.split()]


def clean(spark, month):
    year, mm = month[:4], month[4:]
    partition = f"year={year}/month={mm}"
    raw = (spark.read.schema(SCHEMA)
           .option("header", True).option("enforceSchema", False).option("escape", '"')
           .csv(f"{BASE}/bronze/trips/{partition}/*.csv"))

    seconds = F.col("ended_at").cast("double") - F.col("started_at").cast("double")
    first = Window.partitionBy("ride_id").orderBy("started_at", "ended_at")
    reason = (F.when(F.row_number().over(first) > 1, "doublon")
              .when(F.col("started_at").isNull() | F.col("ended_at").isNull(), "date_invalide")
              .when(seconds <= 0, "duree_negative_ou_nulle")
              .when(seconds > 86400, "duree_sup_24h")
              .when(F.col("start_station_id").isNull(), "station_depart_manquante")
              .when(~F.coalesce(F.col("start_lat").between(40.4, 41.0)
                                & F.col("start_lng").between(-74.3, -73.6), F.lit(False)),
                    "hors_new_york")
              .otherwise("valide"))
    flagged = raw.withColumn("motif", reason).persist()

    # haversine, en kilomètres ; vide si l'arrivée est inconnue
    a = (F.pow(F.sin(F.radians(F.col("end_lat") - F.col("start_lat")) / 2), 2)
         + F.cos(F.radians("start_lat")) * F.cos(F.radians("end_lat"))
         * F.pow(F.sin(F.radians(F.col("end_lng") - F.col("start_lng")) / 2), 2))
    silver = (flagged.filter("motif = 'valide'").drop("motif")
              .withColumn("duration_min", seconds / 60)
              .withColumn("distance_km", 2 * 6371 * F.asin(F.sqrt(a)))
              .withColumn("date", F.to_date("started_at"))
              .withColumn("hour", F.hour("started_at"))
              .withColumn("weekday", F.dayofweek("started_at"))  # 1 = dimanche
              .withColumn("is_weekend", F.col("weekday").isin(1, 7))
              .withColumn("is_holiday", F.date_format("date", "yyyy-MM-dd").isin(HOLIDAYS)))
    silver.coalesce(8).write.mode("overwrite").parquet(f"{BASE}/silver/trips/{partition}")

    counts = {r["motif"]: r["count"] for r in flagged.groupBy("motif").count().collect()}
    spark.createDataFrame(list(counts.items()), "motif STRING, lignes LONG") \
        .coalesce(1).write.mode("overwrite").parquet(f"{BASE}/silver/quality/{partition}")
    flagged.unpersist()

    bronze = sum(counts.values())
    written = spark.read.parquet(f"{BASE}/silver/trips/{partition}").count()
    rejects = bronze - counts.get("valide", 0)
    if written + rejects != bronze:
        raise RuntimeError(f"{month} : silver + rejets différent de bronze")
    print(f"BILAN {month} : bronze={bronze} silver={written} rejets={rejects} {counts}", flush=True)


def main():
    spark = (SparkSession.builder.appName("clean_trips")
             .config("spark.sql.session.timeZone", "UTC")  # garde l'heure de New York telle quelle
             .config("spark.sql.shuffle.partitions", 64)
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    for month in sys.argv[1:] or MONTHS:
        clean(spark, month)
    spark.stop()


if __name__ == "__main__":
    main()
