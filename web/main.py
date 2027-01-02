"""T20, T26 — API du tableau de bord ; sert aussi la page React compilée.

Entrées : tables Cassandra de cassandra/schema.cql (temps réel et gold)
Sorties : GET /api/... (JSON), documentation sur /docs
Lancer : docker compose up -d web, puis http://localhost:8000
Tester : docker compose exec web python test_main.py
"""
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from cassandra.cluster import Cluster
from fastapi import FastAPI

COLUMNS = ("station_id, name, lat, lon, region_id, bikes, ebikes, docks, "
           "fill_ratio, is_empty, is_full, is_installed, ts")


@asynccontextmanager
async def lifespan(app):
    cluster = Cluster([os.environ.get("CASSANDRA_HOST", "localhost")])
    app.state.session = cluster.connect(os.environ.get("CASSANDRA_KEYSPACE", "bikeflow"))
    yield
    cluster.shutdown()


app = FastAPI(title="BikeFlow NYC", lifespan=lifespan)


def query(cql, *params):
    return [r._asdict() for r in app.state.session.execute(cql, params)]


def utc(ts):
    # Cassandra rend des heures UTC sans fuseau : le Z évite un décalage dans le navigateur.
    return ts.isoformat() + "Z"


def now():
    return datetime.now(timezone.utc).replace(tzinfo=None)


@app.get("/api/stations")
def stations():
    """Dernier état des stations en service."""
    # Lecture complète voulue : une ligne par station, environ 2 500 au total.
    rows = list(app.state.session.execute(f"SELECT {COLUMNS} FROM station_status_live"))
    return {
        "updated_at": utc(max(r.ts for r in rows)) if rows else None,
        "stations": [
            {k: v for k, v in r._asdict().items() if k not in ("ts", "is_installed")}
            for r in rows
            if r.is_installed and r.fill_ratio is not None and r.lat is not None
        ],
    }


@app.get("/api/stations/{station_id}/history")
def station_history(station_id: str):
    """Les dernières 24 h d'une station, de la plus ancienne à la plus récente."""
    since = now() - timedelta(hours=24)
    rows = []
    for day in (since.date(), now().date()):  # une partition par jour
        rows += query("SELECT ts, bikes, docks FROM station_status_history "
                      "WHERE station_id = %s AND day = %s AND ts >= %s ORDER BY ts ASC", station_id, day, since)
    return [{**r, "ts": utc(r["ts"])} for r in rows]


@app.get("/api/alerts")
def alerts():
    """Stations vides ou pleines à la dernière fenêtre calculée, les plus anciennes d'abord."""
    for day in (now().date(), now().date() - timedelta(days=1)):
        last = query("SELECT ts FROM station_alerts WHERE day = %s LIMIT 1", day)
        if last:
            rows = query("SELECT station_id, name, alert_type, minutes, usual_net_flow "
                         "FROM station_alerts WHERE day = %s AND ts = %s", day, last[0]["ts"])
            return {"updated_at": utc(last[0]["ts"]), "alerts": sorted(rows, key=lambda r: -r["minutes"])}
    return {"updated_at": None, "alerts": []}


@app.get("/api/predictions")
def predictions():
    """Stations annoncées vides ou pleines dans 30 min, les plus probables d'abord."""
    # Lecture complète voulue : une ligne par station.
    rows = [r for r in query("SELECT station_id, target_ts, prediction, p_empty, p_full FROM station_predictions")
            if r["prediction"] in ("vide", "pleine")]
    for r in rows:
        r["target_ts"] = utc(r["target_ts"])
        p_empty, p_full = r.pop("p_empty"), r.pop("p_full")
        r["probability"] = p_empty if r["prediction"] == "vide" else p_full
    return sorted(rows, key=lambda r: -r["probability"])


@app.get("/api/days")
def days():
    """Un résumé par jour, sur toute la période."""
    # Lecture complète voulue : environ 1 100 lignes en tout.
    rows = query("SELECT day, trips, member_share, electric_share, temperature_c, precipitation_mm FROM daily_summary")
    return sorted(({**r, "day": str(r["day"])} for r in rows), key=lambda r: r["day"])


@app.get("/api/months/{year_month}")
def month(year_month: str):
    """Heures de pointe et trajets les plus fréquentés d'un mois (AAAA-MM)."""
    hours = {}
    for r in query("SELECT hour, member_casual, trips FROM hourly_usage WHERE year_month = %s", year_month):
        hours.setdefault(r["hour"], {"hour": r["hour"], "member": 0, "casual": 0})[r["member_casual"]] += r["trips"]
    return {
        "hours": list(hours.values()),
        "routes": query("SELECT rank, start_station_name, end_station_name, trips "
                        "FROM top_routes WHERE year_month = %s LIMIT 10", year_month),
    }


@app.get("/api/bigdata")
def bigdata():
    """Benchmark Pandas/Spark et métriques des modèles ; quelques dizaines de lignes en tout."""
    return {
        "benchmark": sorted(query("SELECT engine, months, rows, seconds, peak_memory_mb FROM benchmark_results"),
                            key=lambda r: (r["months"], r["engine"])),
        "metrics": query("SELECT model, algorithm, metric, value FROM model_metrics"),
    }


app.frontend("/", directory="dist")
