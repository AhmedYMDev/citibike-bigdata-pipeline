"""Test du jeu de données, sans HDFS ni Cassandra (commande dans build_snapshot_dataset.py)."""
from pyspark.sql import SparkSession

from build_snapshot_dataset import enrich, examples
from stream_status import indicators

spark = SparkSession.builder.config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", 1).getOrCreate()

START = 1767571200  # lundi 5 janvier 2026, 00:00 UTC, donc dimanche 19 h à New York


def rows(sid, bikes, minutes, installed=1):
    """Une station de 10 places, un instantané par minute."""
    return [(sid, START + 60 * m, bikes(m), 0, 10 - bikes(m), installed) for m in minutes]


hour = range(61)
raw = spark.createDataFrame(
    rows("se_vide", lambda m: max(0, 10 - m // 5), hour)  # 10 vélos au départ, 0 à partir de la minute 50
    + rows("voisine", lambda m: 5, [-1, *hour[1:]])  # minute 0 ratée, mais la précédente existe
    + rows("trou", lambda m: 5, hour[1:])  # minute 0 ratée, rien à côté
    + rows("sans_futur", lambda m: 5, hour[:60]) + rows("arretee", lambda m: 5, hour, installed=0),
    "station_id STRING, last_updated LONG, num_bikes_available INT, num_ebikes_available INT, num_docks_available INT, is_installed INT")
info = spark.createDataFrame([("se_vide", 10)], "station_id STRING, capacity INT")
profile = spark.createDataFrame([("se_vide", 1, 19, -2.5), ("se_vide", 2, 0, 99.0)],
                                "station_id STRING, weekday INT, hour INT, avg_net_flow DOUBLE")
found = {(r.station_id, (r.ts.timestamp() - START) / 60): r
         for r in enrich(examples(indicators(raw)), info, profile).collect()}

# Il faut 30 minutes connues avant et 30 après.
assert set(found) == {("se_vide", 30), ("voisine", 29), ("voisine", 30)}, found.keys()
r = found["se_vide", 30]
assert (r.bikes, r.delta_10, r.delta_20, r.delta_30) == (4, -2, -4, -6), r
assert (r.state, r.label) == ("normal", "vide"), r
assert (r.weekday, r.hour, r.capacity, r.avg_net_flow) == (1, 19, 10, -2.5), r
print("TEST OK")
