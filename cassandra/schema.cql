-- T04 — Une table par requête du tableau de bord, jamais d'ALLOW FILTERING.
-- Appliqué par le service cassandra-init ; relançable sans risque.
-- Heures en UTC, sauf weekday et hour : heure de New York, weekday 1 = dimanche (comme clean_trips.py).

CREATE KEYSPACE IF NOT EXISTS bikeflow
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- ---------- Étudiant A : temps réel ----------
CREATE TABLE IF NOT EXISTS bikeflow.station_info (
  station_id text PRIMARY KEY, short_name text, name text,
  lat double, lon double, capacity int, region_id text
);

-- Nom et position recopiés ici : Cassandra ne fait pas de jointure, la carte lit une seule table.
CREATE TABLE IF NOT EXISTS bikeflow.station_status_live (
  station_id text PRIMARY KEY, ts timestamp,
  name text, lat double, lon double, capacity int, region_id text,
  bikes int, ebikes int, docks int, is_installed boolean,
  fill_ratio double, is_empty boolean, is_full boolean
);

CREATE TABLE IF NOT EXISTS bikeflow.station_status_history (
  station_id text, day date, ts timestamp,
  bikes int, ebikes int, docks int, fill_ratio double,
  PRIMARY KEY ((station_id, day), ts)
) WITH CLUSTERING ORDER BY (ts DESC) AND default_time_to_live = 604800;

CREATE TABLE IF NOT EXISTS bikeflow.station_alerts (
  day date, ts timestamp, station_id text,
  name text, alert_type text, minutes int, usual_net_flow double,
  PRIMARY KEY ((day), ts, station_id)
) WITH CLUSTERING ORDER BY (ts DESC, station_id ASC);

CREATE TABLE IF NOT EXISTS bikeflow.station_predictions (
  station_id text PRIMARY KEY, ts timestamp, target_ts timestamp,
  prediction text, p_empty double, p_full double
);

-- ---------- Étudiant B : batch ----------
CREATE TABLE IF NOT EXISTS bikeflow.station_hourly_profile (
  station_id text, weekday int, hour int,
  avg_departures double, avg_arrivals double, avg_net_flow double,
  PRIMARY KEY ((station_id), weekday, hour)
);

CREATE TABLE IF NOT EXISTS bikeflow.daily_summary (
  year_month text, day date,
  trips bigint, member_share double, electric_share double, avg_duration_min double,
  temperature_c double, precipitation_mm double,
  PRIMARY KEY ((year_month), day)
);

CREATE TABLE IF NOT EXISTS bikeflow.top_routes (
  year_month text, rank int,
  start_station_name text, end_station_name text, trips bigint,
  PRIMARY KEY ((year_month), rank)
);

CREATE TABLE IF NOT EXISTS bikeflow.net_flow_forecast (
  station_id text, day date, hour int, net_flow double,
  PRIMARY KEY ((station_id, day), hour)
);

CREATE TABLE IF NOT EXISTS bikeflow.benchmark_results (
  engine text, rows bigint, months int, seconds double, peak_memory_mb double,
  PRIMARY KEY ((engine), rows)
);

CREATE TABLE IF NOT EXISTS bikeflow.hourly_usage (
  year_month text, hour int, weekday int, member_casual text, trips bigint,
  PRIMARY KEY ((year_month), hour, weekday, member_casual)
);

-- Exemple : ('vide_pleine', 'GBT', 'rappel_vide', 0.81) ; la référence est un algorithme comme les autres.
CREATE TABLE IF NOT EXISTS bikeflow.model_metrics (
  model text, algorithm text, metric text, value double,
  PRIMARY KEY ((model), algorithm, metric)
);
