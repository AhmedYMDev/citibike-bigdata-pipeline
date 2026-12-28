"""T20 — API du tableau de bord ; sert aussi la page React compilée.

Entrée : Cassandra bikeflow.station_status_live
Sortie : GET /api/stations (JSON), documentation sur /docs
Lancer : docker compose up -d web, puis http://localhost:8000
Tester : docker compose exec web python test_main.py
"""
import os
from contextlib import asynccontextmanager

from cassandra.cluster import Cluster
from fastapi import FastAPI

COLUMNS = ("station_id, name, lat, lon, region_id, bikes, ebikes, docks, "
           "fill_ratio, is_empty, is_full, is_installed, ts")


@asynccontextmanager
async def lifespan(app):
    cluster = Cluster([os.environ.get("CASSANDRA_HOST", "localhost")])
    app.state.session = cluster.connect("bikeflow")
    yield
    cluster.shutdown()


app = FastAPI(title="BikeFlow NYC", lifespan=lifespan)


@app.get("/api/stations")
def stations():
    """Dernier état des stations en service."""
    # Lecture complète voulue : une ligne par station, environ 2 500 au total.
    rows = list(app.state.session.execute(f"SELECT {COLUMNS} FROM station_status_live"))
    return {
        # Cassandra rend des heures UTC sans fuseau : le Z évite un décalage dans le navigateur.
        "updated_at": max(r.ts for r in rows).isoformat() + "Z" if rows else None,
        "stations": [
            {k: v for k, v in r._asdict().items() if k not in ("ts", "is_installed")}
            for r in rows
            if r.is_installed and r.fill_ratio is not None and r.lat is not None
        ],
    }


app.frontend("/", directory="dist")
