"""Test des calculs, sans Kafka ni Cassandra (commande dans stream_status.py)."""
import json

from pyspark.sql import SparkSession

from stream_status import STATUS, indicators, latest, parse, sustained

spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", 1).getOrCreate()


def msg(sid, t, bikes, docks, installed=1):
    return (json.dumps({"station_id": sid, "last_updated": t, "num_bikes_available": bikes,
                        "num_docks_available": docks, "is_installed": installed}),)


raw = spark.createDataFrame(
    [msg("a", 200, 0, 10), msg("a", 100, 5, 5), msg("b", 200, 8, 0), msg("c", 200, 1, 3),
     msg("hs", 200, 0, 0, installed=0), ("pas du json",), ("{}",)], "value STRING")
rows = {r.station_id: r for r in latest(indicators(parse(raw, STATUS))).collect()}

assert set(rows) == {"a", "b", "c", "hs"}
assert (rows["a"].last_updated, rows["a"].is_empty, rows["a"].is_full) == (200, True, False)
assert (rows["b"].fill_ratio, rows["b"].is_empty, rows["b"].is_full) == (1.0, False, True)
assert (rows["c"].fill_ratio, rows["c"].is_empty, rows["c"].is_full) == (0.25, False, False)
assert (rows["hs"].fill_ratio, rows["hs"].is_empty, rows["hs"].is_full) == (None, False, False)

# Fenêtre [0, 900[ : 15 instantanés, un par minute.
minutes = range(0, 900, 60)
raw = spark.createDataFrame(
    [msg("vide", t, 0, 10) for t in minutes]
    + [msg("pleine", t, 10, 0) for t in minutes]
    + [msg("un_velo", t, int(t == 420), 10) for t in minutes]  # un vélo rendu au milieu
    + [msg("trous", t, 0, 10) for t in range(0, 540, 60)]  # 9 instantanés seulement
    + [msg("doublons", t, 0, 10) for t in range(0, 540, 60)] * 2
    + [msg("sans_place", t, 0, 0) for t in minutes], "value STRING")
alerts = {(r.station_id, r.alert_type) for r in sustained(indicators(parse(raw, STATUS)))
          .filter("ts = timestamp_seconds(900)").collect()}
assert alerts == {("vide", "vide"), ("pleine", "pleine")}, alerts
print("TEST OK")
