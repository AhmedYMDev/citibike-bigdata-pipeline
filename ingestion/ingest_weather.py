#!/usr/bin/env python3
"""Rôle    : ingérer la météo horaire de New York dans HDFS bronze (EF-B5).
Entrées : API archive d'Open-Meteo, du 2024-01-01 au 2026-11-30, heure de New York.
Sorties : /bikeflow/bronze/weather/weather.csv
Lancement (depuis la racine du dépôt) : python3 ingestion/ingest_weather.py
"""
import csv
import io
import json
import os
import subprocess
import urllib.request

URL = os.getenv("WEATHER_URL", "https://archive-api.open-meteo.com/v1/archive"
                "?latitude=40.7128&longitude=-74.006&start_date=2024-01-01&end_date=2026-11-30"
                "&hourly=temperature_2m,precipitation,rain,snowfall,wind_speed_10m,weather_code"
                "&timezone=America%2FNew_York")
COLUMNS = ["time", "temperature_2m", "precipitation", "rain", "snowfall", "wind_speed_10m", "weather_code"]
HDFS = ["docker", "compose", "-f", "docker-compose.zenbook.yml",
        "exec", "-T", "namenode", "hdfs", "dfs"]


def main():
    with urllib.request.urlopen(URL, timeout=120) as response:
        hourly = json.load(response)["hourly"]
    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(COLUMNS)
    writer.writerows(zip(*(hourly[name] for name in COLUMNS)))
    subprocess.run(HDFS + ["-mkdir", "-p", "/bikeflow/bronze/weather"], check=True)
    subprocess.run(HDFS + ["-put", "-f", "-", "/bikeflow/bronze/weather/weather.csv"],
                   input=buffer.getvalue().encode(), check=True)
    print(f"BILAN météo : {len(hourly['time'])} heures enregistrées")


if __name__ == "__main__":
    main()
