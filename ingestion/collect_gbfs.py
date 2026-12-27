#!/usr/bin/env python3
"""Rôle    : collecte de secours des snapshots GBFS, en attendant la chaîne Kafka.
Entrées : flux public GBFS 2.3 de Citi Bike.
Sorties : data/gbfs/<flux>/dt=AAAA-MM-JJ/<last_updated>.json.gz (date UTC)
Lancement (depuis la racine du dépôt) : python3 ingestion/collect_gbfs.py
Aucune dépendance hors bibliothèque standard.
"""
import gzip
import json
import logging
import os
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

DISCOVERY = os.getenv("GBFS_URL", "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json")
OUT = Path(os.getenv("GBFS_OUT", "data/gbfs"))


def fetch(url):
    with urllib.request.urlopen(url, timeout=20) as response:
        return json.load(response)


def discover():
    data = fetch(DISCOVERY)["data"]
    lang = data.get("en") or next(iter(data.values()))
    return {feed["name"]: feed["url"] for feed in lang["feeds"]}


def save(name, payload):
    """Écrit un snapshot ; renvoie False s'il est déjà enregistré."""
    stamp = int(payload["last_updated"])
    day = datetime.fromtimestamp(stamp, timezone.utc).strftime("%Y-%m-%d")
    path = OUT / name / f"dt={day}" / f"{stamp}.json.gz"
    if path.exists():
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.tmp"
    with gzip.open(tmp, "wt", encoding="utf-8") as f:
        json.dump(payload, f, separators=(",", ":"))
    tmp.replace(path)  # jamais de fichier à moitié écrit
    return True


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    urls, next_info = None, 0.0
    while True:
        started = time.monotonic()
        try:
            if urls is None or started >= next_info:
                urls = discover()
                save("station_information", fetch(urls["station_information"]))
                next_info = started + 3600
            payload = fetch(urls["station_status"])
            if save("station_status", payload):
                logging.info("%d stations enregistrées", len(payload["data"]["stations"]))
            else:
                logging.info("snapshot inchangé")
        except Exception:
            logging.exception("échec, nouvel essai au prochain cycle")
        time.sleep(max(0, 60 - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
