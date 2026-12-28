#!/usr/bin/env python3
"""Rôle    : ingérer les trajets Citi Bike dans HDFS bronze (EF-B1 à EF-B4).
Entrées : archives mensuelles de s3.amazonaws.com/tripdata (202401 à 202611).
Sorties : /bikeflow/bronze/trips/year=AAAA/month=MM/*.csv et data/manifest_trips.json
Lancement (depuis la racine du dépôt) :
    python3 ingestion/ingest_trips.py            # les 35 mois
    python3 ingestion/ingest_trips.py 202401     # un ou plusieurs mois
    ZIPS_DIR=../zips python3 ingestion/ingest_trips.py   # zips déjà présents
Chaque CSV est décompressé à la volée vers HDFS, sans copie locale.
"""
import json
import os
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path

BASE_URL = os.getenv("TRIPS_URL", "https://s3.amazonaws.com/tripdata")
ZIPS_DIR = os.getenv("ZIPS_DIR")
MANIFEST = Path("data/manifest_trips.json")
HDFS = ["docker", "compose", "-f", "docker-compose.zenbook.yml",
        "exec", "-T", "namenode", "hdfs", "dfs"]
MONTHS = [f"{y}{m:02d}" for y in (2024, 2025, 2026) for m in range(1, 13)
          if (y, m) != (2026, 12)]


def hdfs(*args):
    subprocess.run(HDFS + list(args), check=True)


def download(month, folder):
    """Utilise l'archive de ZIPS_DIR si elle existe, sinon la télécharge."""
    if ZIPS_DIR:
        for suffix in (".zip", ".csv.zip"):
            local = Path(ZIPS_DIR) / f"{month}-citibike-tripdata{suffix}"
            if local.is_file():
                print(f"{month} : archive locale {local}", flush=True)
                return local
    for suffix in (".zip", ".csv.zip"):
        name = f"{month}-citibike-tripdata{suffix}"
        try:
            urllib.request.urlretrieve(f"{BASE_URL}/{name}", folder / name)
            return folder / name
        except urllib.error.HTTPError as error:
            if error.code not in (403, 404):
                raise
    raise RuntimeError(f"archive introuvable pour {month}")


def put(source, target):
    """Envoie un flux vers HDFS ; renvoie (octets, lignes hors en-tête)."""
    size, newlines, last = 0, 0, b"\n"
    with subprocess.Popen(HDFS + ["-put", "-f", "-", target], stdin=subprocess.PIPE) as proc:
        while chunk := source.read(8 * 1024 * 1024):
            proc.stdin.write(chunk)
            size += len(chunk)
            newlines += chunk.count(b"\n")
            last = chunk[-1:]
    if proc.returncode:
        raise RuntimeError(f"échec de l'écriture HDFS : {target}")
    return size, newlines + (last != b"\n") - 1


def ingest(month):
    target = f"/bikeflow/bronze/trips/year={month[:4]}/month={month[4:]}"
    with tempfile.TemporaryDirectory(dir="data") as tmp:
        with zipfile.ZipFile(download(month, Path(tmp))) as archive:
            members = [m for m in archive.namelist()
                       if m.lower().endswith(".csv") and "__MACOSX" not in m]
            names = [Path(m).name for m in members]
            if not members or len(names) != len(set(names)):
                raise RuntimeError(f"contenu inattendu : {archive.namelist()}")
            hdfs("-rm", "-r", "-f", target)  # efface une tentative interrompue
            hdfs("-mkdir", "-p", target)
            files = []
            for member, name in zip(members, names):
                with archive.open(member) as source:
                    size, rows = put(source, f"{target}/{name}")
                files.append({"name": name, "bytes": size, "rows": rows})
    return {"files": files, "rows": sum(f["rows"] for f in files),
            "ingested_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}


def main():
    MANIFEST.parent.mkdir(exist_ok=True)
    manifest = json.loads(MANIFEST.read_text()) if MANIFEST.exists() else {}
    for month in sys.argv[1:] or MONTHS:
        if month in manifest:
            print(f"{month} : déjà ingéré, ignoré")
            continue
        print(f"{month} : préparation...", flush=True)
        manifest[month] = ingest(month)
        tmp = MANIFEST.with_suffix(".tmp")
        tmp.write_text(json.dumps(manifest, indent=2))
        tmp.replace(MANIFEST)
        print(f"{month} : {manifest[month]['rows']:,} lignes", flush=True)


if __name__ == "__main__":
    main()