"""T22 — Jeu de données du modèle 2 : l'état d'une station à t, et son état 30 minutes plus tard.

Entrées : HDFS /bikeflow/bronze/gbfs ; Cassandra station_info (capacité) et station_hourly_profile (T13)
Sortie  : HDFS /bikeflow/silver/snapshots_features (Parquet, partition date UTC), réécrit en entier
Lancer  : docker compose exec spark-master /opt/spark/bin/spark-submit --conf spark.cores.max=2 /opt/jobs/streaming/build_snapshot_dataset.py
Tester  : docker compose exec spark-master /opt/spark/bin/spark-submit --master 'local[1]' /opt/jobs/streaming/test_build_snapshot_dataset.py

Colonne label : vide, pleine ou normal à t + 30 min. Colonne state : l'état à t, donc la référence « persistance ».
Pour évaluer le modèle, couper par date et jamais au hasard : deux minutes voisines se ressemblent trop.
"""
from pyspark.sql import SparkSession, Window, functions as F

from stream_status import BASE, from_cassandra, indicators

OUTPUT = f"{BASE}/silver/snapshots_features"
# Un instantané par minute, parfois raté : on accepte celui d'à côté, sinon la ligne est écartée.
TOLERANCE = 90


def examples(status):
    """Une ligne par station et par instantané dont le passé (30 min) et le futur (30 min) sont connus."""
    w = Window.partitionBy("station_id").orderBy("last_updated")

    def ago(minutes):
        return F.last("bikes").over(w.rangeBetween(-minutes * 60 - TOLERANCE, -minutes * 60))

    state = F.when(F.col("is_empty"), "vide").when(F.col("is_full"), "pleine").otherwise("normal")
    return (
        # Hors service, ou 0 vélo et 0 place : ni un bon point de départ, ni une bonne réponse.
        status.filter("is_installed AND fill_ratio IS NOT NULL").withColumn("state", state)
        .select(
            "station_id", "ts", "bikes", "ebikes", "docks", "fill_ratio", "state",
            *[(F.col("bikes") - ago(m)).alias(f"delta_{m}") for m in (10, 20, 30)],
            F.first("state").over(w.rangeBetween(30 * 60, 30 * 60 + TOLERANCE)).alias("label"),
        )
        .dropna(subset=["delta_10", "delta_20", "delta_30", "label"])
    )


def enrich(df, info, profile):
    """Capacité, calendrier de New York et flux habituel de la station à cette heure."""
    local = F.from_utc_timestamp("ts", "America/New_York")
    return (
        df.withColumn("weekday", F.dayofweek(local)).withColumn("hour", F.hour(local))  # 1 = dimanche
        .join(F.broadcast(info.select("station_id", "capacity")), "station_id", "left")
        .join(F.broadcast(profile.select("station_id", "weekday", "hour", "avg_net_flow")),
              ["station_id", "weekday", "hour"], "left")
        .withColumn("date", F.to_date("ts"))
    )


def main():
    spark = (
        SparkSession.builder.appName("build_snapshot_dataset")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", 24).getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    status = indicators(spark.read.parquet(f"{BASE}/bronze/gbfs"))
    enrich(examples(status), from_cassandra(spark, "station_info"), from_cassandra(spark, "station_hourly_profile")) \
        .write.mode("overwrite").partitionBy("date").parquet(OUTPUT)

    data = spark.read.parquet(OUTPUT)
    total, minutes, no_profile = data.select(
        F.count("*"), F.countDistinct("ts"), F.sum(F.col("avg_net_flow").isNull().cast("int"))).first()
    print(f"BILAN : {total} exemples, {minutes} minutes utilisables soit {minutes / 1440:.2f} jour(s)")
    if not total:
        return
    print(f"Sans profil habituel : {100 * no_profile / total:.1f} %")
    print("État actuel (lignes) et état 30 minutes plus tard (colonnes) :")
    data.crosstab("state", "label").show()


if __name__ == "__main__":
    main()
