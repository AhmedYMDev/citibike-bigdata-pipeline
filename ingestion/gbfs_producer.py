"""T15 — Producteur GBFS : envoie l'état des stations Citi Bike dans Kafka.

Entrée  : flux public GBFS 2.3 (sans clé)
Sorties : gbfs.station_status (chaque minute), gbfs.station_information (chaque heure)
Lancer  : docker compose up -d gbfs-producer
Tester  : python3 ingestion/test_gbfs_producer.py
"""
import json
import os
import time
import urllib.request

INDEX_URL = "https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json"
POLL_S = 30  # flux renouvelé chaque minute avec un retard variable : à 60 s on en rate
INFO_S = 3600


def fetch(url):
    with urllib.request.urlopen(url, timeout=20) as r:
        return json.load(r)


def feed_urls(index):
    return {f["name"]: f["url"] for f in index["data"]["en"]["feeds"]}


def to_messages(feed):
    """Un message par station ; la clé garde les messages d'une station dans l'ordre."""
    return [
        (s["station_id"], json.dumps({**s, "last_updated": feed["last_updated"]}))
        for s in feed["data"]["stations"]
    ]


def publish(producer, topic, feed):
    errors = []
    messages = to_messages(feed)
    if not messages:
        raise RuntimeError(f"{topic} : flux vide")
    for key, value in messages:
        producer.produce(topic, value, key, on_delivery=lambda e, _: e and errors.append(e))
    pending = producer.flush(30)
    if errors or pending:
        raise RuntimeError(f"{topic} : {len(errors)} erreurs, {pending} en attente")
    print(f"{time.strftime('%F %T')} {topic} : {len(messages)} messages", flush=True)


def main():
    from confluent_kafka import Producer

    producer = Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 100,
    })
    urls, next_info, last_updated = None, 0, None
    while True:
        start = time.monotonic()
        # Une panne réseau ne doit pas arrêter la collecte : on réessaie au tour suivant.
        try:
            if start >= next_info or urls is None:
                urls = feed_urls(fetch(INDEX_URL))
            status = fetch(urls["station_status"])
            # shortcut: mémoire perdue au redémarrage, un instantané peut être envoyé deux fois ;
            # sans effet car les écritures Cassandra sont idempotentes.
            if status["last_updated"] != last_updated:
                publish(producer, "gbfs.station_status", status)
                last_updated = status["last_updated"]
            # En dernier : une panne de ce flux ne bloque pas la collecte de l'état.
            if start >= next_info:
                publish(producer, "gbfs.station_information", fetch(urls["station_information"]))
                next_info = start + INFO_S
        except Exception as e:
            print(f"{time.strftime('%F %T')} ERREUR {type(e).__name__} : {e}", flush=True)
        time.sleep(max(0, POLL_S - (time.monotonic() - start)))


if __name__ == "__main__":
    main()
