"""T17, T18, T19 — État des stations en direct et alertes.

Entrées : topics Kafka gbfs.station_status et gbfs.station_information
Sorties : Cassandra station_info, station_status_live, station_status_history, station_alerts
          HDFS /bikeflow/bronze/gbfs (Parquet, partitions date/hour), pour le modèle 2
Lancer  : docker compose up -d stream-status
Tester  : docker compose exec spark-master /opt/spark/bin/spark-submit --master 'local[1]' /opt/jobs/streaming/test_stream_status.py
"""
from datetime import timedelta

from pyspark.sql import SparkSession, functions as F

BASE = "/bikeflow"
STATUS = """station_id STRING, last_updated LONG, last_reported LONG,
num_bikes_available INT, num_ebikes_available INT, num_bikes_disabled INT,
num_docks_available INT, num_docks_disabled INT,
is_installed INT, is_renting INT, is_returning INT"""
INFO = """station_id STRING, short_name STRING, name STRING,
lat DOUBLE, lon DOUBLE, capacity INT, region_id STRING, last_updated LONG"""


def parse(df, schema):
    """JSON Kafka → colonnes. Un message illisible est écarté : il reste dans Kafka."""
    return (
        df.select(F.from_json(F.col("value").cast("string"), schema).alias("m"))
        .select("m.*")
        .filter("station_id IS NOT NULL AND last_updated IS NOT NULL")
    )


def latest(df):
    """Dernier message de chaque station."""
    cols = [c for c in df.columns if c != "station_id"]
    return (
        df.groupBy("station_id")
        .agg(F.max_by(F.struct(*cols), "last_updated").alias("m"))
        .select("station_id", "m.*")
    )


def indicators(status):
    bikes, docks = F.col("num_bikes_available"), F.col("num_docks_available")
    installed = F.col("is_installed") == 1
    return status.select(
        "station_id", "last_updated",
        F.timestamp_seconds("last_updated").alias("ts"),
        bikes.alias("bikes"), F.col("num_ebikes_available").alias("ebikes"), docks.alias("docks"),
        installed.alias("is_installed"),
        F.when(bikes + docks > 0, bikes / (bikes + docks)).alias("fill_ratio"),
        # Une station hors service n'est ni vide ni pleine.
        (installed & (bikes == 0)).alias("is_empty"),
        (installed & (docks == 0)).alias("is_full"),
    )


def sustained(status):
    """Stations vides ou pleines pendant toute une fenêtre de 15 min, recalculée toutes les 5 min."""
    return (
        status.filter("fill_ratio IS NOT NULL")  # 0 vélo et 0 place : station inutilisable, pas une alerte
        .groupBy(F.window("ts", "15 minutes", "5 minutes"), "station_id")
        .agg(F.min("is_empty").alias("empty"), F.min("is_full").alias("full"),
             F.size(F.collect_set("last_updated")).alias("snapshots"))
        # 10 instantanés sur 15 : tolère les minutes ratées, refuse une fenêtre presque sans données.
        .filter("snapshots >= 10 AND (empty OR full)")
        .select("station_id", F.col("window.end").alias("ts"),
                F.when(F.col("empty"), "vide").otherwise("pleine").alias("alert_type"))
    )


def from_cassandra(spark, table):
    return (
        spark.read.format("org.apache.spark.sql.cassandra")
        .options(keyspace="bikeflow", table=table).load()
    )


def to_cassandra(df, table):
    df.write.format("org.apache.spark.sql.cassandra").mode("append").options(
        keyspace="bikeflow", table=table
    ).save()


def write_info(batch, _):
    to_cassandra(latest(batch).drop("last_updated"), "station_info")


def write_status(batch, _):
    # Un lot rejoué réécrit les mêmes clés : aucun doublon.
    batch = batch.persist()
    history = batch.withColumn("day", F.to_date("ts"))
    to_cassandra(
        history.select("station_id", "day", "ts", "bikes", "ebikes", "docks", "fill_ratio"),
        "station_status_history",
    )
    info = from_cassandra(batch.sparkSession, "station_info").drop("short_name")
    live = latest(batch).drop("last_updated").join(F.broadcast(info), "station_id", "left")
    to_cassandra(live, "station_status_live")
    batch.unpersist()


def write_alerts(batch, _):
    spark = batch.sparkSession
    batch = batch.persist()
    names = from_cassandra(spark, "station_info").select("station_id", "name")
    # Fenêtres dans l'ordre : la durée d'une alerte prolonge celle d'il y a 5 min.
    for (ts,) in batch.select("ts").distinct().orderBy("ts").collect():
        previous_ts = ts - timedelta(minutes=5)
        previous = (
            from_cassandra(spark, "station_alerts")
            .filter((F.col("day") == F.lit(previous_ts.date())) & (F.col("ts") == F.lit(previous_ts)))
            .select("station_id", "alert_type", F.col("minutes").alias("before"))
        )
        # Même convention que clean_trips.py : heure de New York, 1 = dimanche.
        local = F.from_utc_timestamp(F.lit(ts), "America/New_York")
        profile = (
            from_cassandra(spark, "station_hourly_profile")
            .filter((F.col("weekday") == F.dayofweek(local)) & (F.col("hour") == F.hour(local)))
            .select("station_id", F.col("avg_net_flow").alias("usual_net_flow"))
        )
        alerts = (
            batch.filter(F.col("ts") == F.lit(ts))
            .join(previous, ["station_id", "alert_type"], "left")
            .join(names, "station_id", "left").join(profile, "station_id", "left")
            .withColumn("minutes", F.coalesce(F.col("before") + 5, F.lit(15)))
            .withColumn("day", F.to_date("ts")).drop("before")
        )
        to_cassandra(alerts, "station_alerts")
    batch.unpersist()


def main():
    spark = (
        SparkSession.builder.appName("stream_status")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", 3)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    def topic(name):
        return (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", "kafka:19092")
            .option("subscribe", name)
            .option("startingOffsets", "earliest")
            # Après une longue panne, le retard est rattrapé par morceaux.
            .option("maxOffsetsPerTrigger", 500000)
            .load()
        )

    def checkpoint(name):
        return f"{BASE}/checkpoints/{name}"

    info = (
        parse(topic("gbfs.station_information"), INFO).writeStream.queryName("info")
        .foreachBatch(write_info).option("checkpointLocation", checkpoint("station_info"))
    )
    # Référentiel complet avant le premier état, sinon la carte n'aurait pas les positions.
    info.trigger(availableNow=True).start().awaitTermination()
    spark.streams.resetTerminated()  # sinon awaitAnyTermination() rend la main aussitôt
    info.trigger(processingTime="10 minutes").start()

    status = parse(topic("gbfs.station_status"), STATUS)
    (
        indicators(status).writeStream.queryName("status").foreachBatch(write_status)
        .option("checkpointLocation", checkpoint("station_status"))
        .trigger(processingTime="10 seconds").start()
    )
    (
        # Un instantané peut arriver 2 min en retard ; ensuite la fenêtre est close.
        sustained(indicators(status).withWatermark("ts", "2 minutes"))
        .writeStream.queryName("alerts").outputMode("append").foreachBatch(write_alerts)
        .option("checkpointLocation", checkpoint("station_alerts"))
        .trigger(processingTime="1 minute").start()
    )
    # Un fichier toutes les 10 min : HDFS supporte mal les milliers de petits fichiers.
    (
        status.withColumn("ts", F.timestamp_seconds("last_updated"))
        .withColumn("date", F.to_date("ts")).withColumn("hour", F.hour("ts"))
        .coalesce(1).writeStream.queryName("archive").format("parquet")
        .partitionBy("date", "hour").option("path", f"{BASE}/bronze/gbfs")
        .option("checkpointLocation", checkpoint("gbfs_archive"))
        .trigger(processingTime="10 minutes").start()
    )
    # Si un flux s'arrête, le job échoue et Docker le relance depuis les checkpoints.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
