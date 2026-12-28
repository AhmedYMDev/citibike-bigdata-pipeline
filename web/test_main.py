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
assert b'id="root"' in get("/")
print("TEST OK :", len(rows), "stations, état à", data["updated_at"])
