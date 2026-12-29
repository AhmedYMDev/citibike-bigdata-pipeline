"""Rôle    : calculer les tables gold à partir des trajets propres (T10 ; EF-A1 à A3, part de A4).
Entrées : /bikeflow/silver/trips
Sorties : /bikeflow/gold/{hourly_usage,daily_summary,top_stations,top_routes,station_hourly_profile}
Lancement : spark-submit /opt/jobs/batch/batch_analytics.py [202401 ...]  (sans mois : tout)
Les stations sont identifiées par leur identifiant court (short_name) ; l'UUID vient avec T09.
"""
import os
import sys

from pyspark.sql import SparkSession, Window, functions as F

BASE = os.getenv("BIKEFLOW_BASE", "hdfs://namenode:8020/bikeflow")


def share(condition):
    return F.avg(condition.cast("int"))


def top20(df, keys):
    counts = df.groupBy("year_month", *keys).count().withColumnRenamed("count", "trips")
    order = Window.partitionBy("year_month").orderBy(F.desc("trips"), *keys)
    return counts.withColumn("rank", F.row_number().over(order)).filter("rank <= 20")


def save(df, name):
    df.coalesce(4).write.mode("overwrite").parquet(f"{BASE}/gold/{name}")
    print(f"BILAN {name} : {df.sparkSession.read.parquet(f'{BASE}/gold/{name}').count()} lignes", flush=True)


def main():
    spark = (SparkSession.builder.appName("batch_analytics")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    trips = spark.read.parquet(f"{BASE}/silver/trips")
    if sys.argv[1:]:
        trips = trips.filter((F.col("year") * 100 + F.col("month")).isin([int(m) for m in sys.argv[1:]]))
    trips = trips.withColumn("year_month", F.date_format("date", "yyyy-MM"))

    save(trips.groupBy("year_month", "weekday", "hour", "member_casual")
         .agg(F.count("*").alias("trips")), "hourly_usage")

    save(trips.groupBy("year_month", F.col("date").alias("day")).agg(
        F.count("*").alias("trips"),
        share(F.col("member_casual") == "member").alias("member_share"),
        share(F.col("rideable_type") == "electric_bike").alias("electric_share"),
        F.avg("duration_min").alias("avg_duration_min")), "daily_summary")

    save(top20(trips, ["start_station_id", "start_station_name"]), "top_stations")
    save(top20(trips.filter("end_station_name IS NOT NULL"),
               ["start_station_name", "end_station_name"]), "top_routes")

    # Profil moyen par station, jour de semaine et heure (arrivées datées à la fin du trajet)
    departures = trips.select(F.col("start_station_id").alias("station_id"),
                              F.col("started_at").alias("t"), F.lit(1).alias("dep"), F.lit(0).alias("arr"))
    arrivals = trips.filter("end_station_id IS NOT NULL").select(
        F.col("end_station_id").alias("station_id"),
        F.col("ended_at").alias("t"), F.lit(0).alias("dep"), F.lit(1).alias("arr"))
    events = departures.unionByName(arrivals).withColumn("day", F.to_date("t"))

    totals = events.groupBy("station_id", F.dayofweek("t").alias("weekday"), F.hour("t").alias("hour")) \
        .agg(F.sum("dep").alias("dep"), F.sum("arr").alias("arr"))
    # Nombre de lundis, mardis... pendant lesquels chaque station a existé
    calendar = trips.select(F.col("date").alias("day")).distinct()
    active = events.groupBy("station_id").agg(F.min("day").alias("first"), F.max("day").alias("last"))
    n_days = active.join(F.broadcast(calendar), F.col("day").between(F.col("first"), F.col("last"))) \
        .groupBy("station_id", F.dayofweek("day").alias("weekday")).count()

    save(totals.join(n_days, ["station_id", "weekday"]).select(
        "station_id", "weekday", "hour",
        (F.col("dep") / F.col("count")).alias("avg_departures"),
        (F.col("arr") / F.col("count")).alias("avg_arrivals"),
        ((F.col("arr") - F.col("dep")) / F.col("count")).alias("avg_net_flow")),
        "station_hourly_profile")
    spark.stop()


if __name__ == "__main__":
    main()
