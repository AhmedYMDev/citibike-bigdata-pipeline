"""Test de l'API en marche : docker compose exec web python test_main.py"""
import json
import urllib.request


def get(path):
    with urllib.request.urlopen(f"http://localhost:8000{path}", timeout=20) as r:
        return r.read()


data = json.loads(get("/api/stations"))
rows = data["stations"]
assert data["updated_at"].endswith("Z")
assert len(rows) > 2000, len(rows)
assert all(0 <= s["fill_ratio"] <= 1 and s["name"] for s in rows)
assert all(s["is_empty"] == (s["bikes"] == 0) and s["is_full"] == (s["docks"] == 0) for s in rows)
history = json.loads(get(f"/api/stations/{rows[0]['station_id']}/history"))
assert [r["ts"] for r in history] == sorted(r["ts"] for r in history)
alerts = json.loads(get("/api/alerts"))["alerts"]
assert all(a["alert_type"] in ("vide", "pleine") and a["minutes"] >= 15 for a in alerts)
predictions = [p["probability"] for p in json.loads(get("/api/predictions"))]
assert predictions == sorted(predictions, reverse=True)
days = json.loads(get("/api/days"))
month = json.loads(get(f"/api/months/{days[-1]['day'][:7] if days else '2026-11'}"))
assert set(month) == {"hours", "routes"} and set(json.loads(get("/api/bigdata"))) == {"benchmark", "metrics"}
assert b'id="root"' in get("/")
print("TEST OK :", len(rows), "stations, état à", data["updated_at"],
      "|", len(history), "relevés,", len(alerts), "alertes,", len(days), "jours")
