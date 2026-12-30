"""Rôle    : effet de la météo sur la demande (T12, EF-A5) et météo dans daily_summary.
Entrées : /bikeflow/bronze/weather et /bikeflow/gold/daily_summary
Sorties : /bikeflow/silver/weather, /bikeflow/gold/weather_effect,
          colonnes temperature_c et precipitation_mm de bikeflow.daily_summary (Cassandra)
Lancement : comme batch_to_cassandra.py (connecteur Cassandra nécessaire).
"""
import os

from pyspark.sql import SparkSession, functions as F

BASE = os.getenv("BIKEFLOW_BASE", "hdfs://namenode:8020/bikeflow")
DRY_RUN = os.getenv("DRY_RUN")
SCHEMA = """time TIMESTAMP, temperature_2m DOUBLE, precipitation DOUBLE, rain DOUBLE,
snowfall DOUBLE, wind_speed_10m DOUBLE, weather_code INT"""


def main():
    spark = (SparkSession.builder.appName("weather_analytics")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    hourly = spark.read.schema(SCHEMA).option("header", True).csv(f"{BASE}/bronze/weather/weather.csv")
    hourly.coalesce(1).write.mode("overwrite").parquet(f"{BASE}/silver/weather")

    daily = hourly.groupBy(F.to_date("time").alias("day")).agg(
        F.avg("temperature_2m").alias("temperature_c"),
        F.sum("precipitation").alias("precipitation_mm"))
    joined = spark.read.parquet(f"{BASE}/gold/daily_summary").join(daily, "day").persist()

    t = F.col("temperature_c")
    effect = (joined
              .withColumn("temperature", F.when(t < 5, "1. moins de 5 °C").when(t < 15, "2. de 5 à 15 °C")
                          .when(t < 25, "3. de 15 à 25 °C").otherwise("4. 25 °C et plus"))
              .withColumn("pluie", F.when(F.col("precipitation_mm") >= 1, "oui").otherwise("non"))
              .groupBy("temperature", "pluie")
              .agg(F.count("*").alias("jours"), F.round(F.avg("trips")).alias("trajets_par_jour"))
              .orderBy("temperature", "pluie"))
    effect.coalesce(1).write.mode("overwrite").parquet(f"{BASE}/gold/weather_effect")
    effect.show(20, False)

    rows = joined.select("year_month", "day", "temperature_c", "precipitation_mm")
    if not DRY_RUN:
        rows.write.format("org.apache.spark.sql.cassandra") \
            .options(keyspace="bikeflow", table="daily_summary").mode("append").save()
    print(f"BILAN météo : {rows.count()} jours avec météo", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
