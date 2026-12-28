#!/usr/bin/env bash
# T16 — Crée les topics Kafka. Relançable sans risque (--if-not-exists).
set -euo pipefail
topic() { /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --replication-factor 1 "$@"; }

# 30 jours : l'archive HDFS (T18) pourra relire toute la collecte depuis le premier jour.
topic --topic gbfs.station_status --partitions 3 \
  --config retention.ms=2592000000 --config compression.type=zstd
# Compacté : Kafka garde la dernière fiche de chaque station.
topic --topic gbfs.station_information --partitions 1 \
  --config cleanup.policy=compact --config compression.type=zstd
