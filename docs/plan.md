# Plan de travail et répartition des tâches — BikeFlow NYC

> Complète le [cahier des charges](cahier_des_charges/cahier_des_charges.pdf) (source LaTeX : `cahier_des_charges/cahier_des_charges.tex`). Version 1.0 — 13 décembre 2026.

## 1. Principe de répartition

| | Étudiant A — Mac M4 Pro, 24 Go | Étudiant B — Asus ZenBook, i7 10e gén., 16 Go, 1 To, Windows + WSL2 |
|---|---|---|
| **Rôle** | Temps réel et service | Batch, data lake et ML |
| **Chaîne possédée** | GBFS → Kafka → Spark Streaming → Cassandra → FastAPI → React | S3 → HDFS bronze → silver → gold → MLlib → Cassandra |
| **Technos pratiquées** | Kafka, Structured Streaming, Cassandra, HDFS (archive), MLlib (scoring) | HDFS, Spark batch, Spark SQL, MLlib (entraînement), Cassandra (écriture) |
| **Machine d'exécution** | Le Mac fait tourner le temps réel 24 h/24, Cassandra de démo et la **démo finale** | Le ZenBook exécute **tout le batch sur les 35 mois** (HDFS en natif amd64, 1 To de disque) et l'entraînement MLlib |

**Pourquoi cette répartition.** Chaque étudiant possède une tranche complète qui traverse Spark, HDFS et Cassandra, donc chacun peut expliquer toute la pile. Le temps réel doit tourner 24 h/24 pour accumuler les snapshots du modèle 2 : il va donc sur le Mac, qui reste allumé et dispose de la mémoire. Le batch demande surtout du disque et de longs calculs : le ZenBook (1 To, 16 Go, processeur amd64 donc HDFS sans émulation) peut traiter les 35 mois. Les résultats gold (quelques centaines de Mo) sont écrits dans le Cassandra du Mac par le réseau local (port 9042) ou copiés en Parquet.

**Points de contact entre A et B** (à figer en S1, car la question des alertes et le modèle 2 relient les deux côtés) :

1. Le schéma Cassandra (`cassandra/schema.cql`).
2. Le référentiel stations `short_name` ↔ `station_id` (UUID).
3. La table `station_hourly_profile` (produite par B, lue par le streaming de A).
4. Le format des snapshots archivés dans `/bikeflow/bronze/gbfs/` (produits par A, lus par B pour le modèle 2).
5. Le `PipelineModel` du modèle 2 (entraîné par B, chargé par A).
6. Les échanges entre machines : gold → Cassandra du Mac (réseau local, port 9042) ; snapshots GBFS Mac → ZenBook (`hdfs dfs -get` + copie) ; modèles ZenBook → Mac.

## 2. Liste des tâches T01 → T28

Légende : **A** = étudiant A, **B** = étudiant B, **A+B** = commun (le premier nommé pilote). Charge en jours-personne (j).

### Semaine 1 — Fondations (14 → 20 déc.)

| ID | Tâche | Resp. | Dépend de | Charge | Livrable / critère de fin |
|----|-------|-------|-----------|--------|---------------------------|
| T01 | Créer le dépôt Git : arborescence, `.gitignore` (data/, *.zip, *.csv, *.parquet, checkpoints/), README squelette | A | — | 0,5 j | Dépôt cloné par B |
| T02 | `docker-compose.yml` : namenode, datanode, spark-master, spark-worker, kafka (KRaft), cassandra, app ; `hadoop.env` ; versions figées | A | T01 | 1,5 j | `docker compose up -d` OK ; UI HDFS :9870 et Spark :8080 ; `cqlsh` répond ; topic test créé |
| T03 | Valider la stack sur le ZenBook : `docker-compose.zenbook.yml` (sans `platform: amd64`, worker 5 Go / 4 cœurs), `.wslconfig` (10 Go, 6 processeurs), notes WSL2 dans le README | B | T02 | 1 j | Même stack démarrée sur le ZenBook ; un job Spark lit HDFS |
| T04 | Modèle de données Cassandra : `schema.cql` (10 tables, clés, TTL) | A+B | T02 | 0,5 j | Schéma relu et validé par les deux, appliqué sans erreur |
| T05 | Contrat de données : schémas silver trips, message Kafka, snapshot GBFS, chemins HDFS | B+A | — | 0,5 j | Section « Schémas » du README |
| T06 | `ingest_trips.py` : téléchargement mois par mois → HDFS bronze, manifeste, idempotence | B | T02 | 1,5 j | Testé sur 1 mois, puis **les 35 mois ingérés sur le ZenBook** |
| T15 | `gbfs_producer.py` : découverte des flux via `gbfs.json`, poll 30 s, 1 message par station (clé `station_id`) vers Kafka | A | T02 | 1 j | `kafka-console-consumer` affiche environ 2 500 messages par minute ; **producteur lancé en continu** |
| T16 | Topics Kafka : `gbfs.station_status` (3 partitions, rétention 30 j, compression zstd : environ 1,5 Go/j de JSON brut), `gbfs.station_information` (compacté) | A | T02 | 0,5 j | `kafka-topics --describe` conforme |

### Semaine 2 — MVP de bout en bout (21 → 27 déc.)

| ID | Tâche | Resp. | Dépend de | Charge | Livrable / critère de fin |
|----|-------|-------|-----------|--------|---------------------------|
| T07 | Contrôle qualité bronze : lignes par mois et par jour, comparaison au manifeste, anomalies (packaging et `ride_id` d'avr./oct./nov. 2026) | B | T06 | 0,5 j | Rapport qualité dans `notebooks/` |
| T08 | `clean_trips.py` : bronze → silver (schéma explicite, IDs en chaîne, dédoublonnage, filtres, colonnes dérivées, Parquet partitionné) | B | T05, T06 | 1,5 j | `count(silver) + rejets = count(bronze)` pour chaque mois |
| T09 | Référentiel stations `short_name` ↔ UUID (depuis `station_information`) + stations historiques sans correspondance | B | T08, T15 | 0,5 j | Taux de correspondance mesuré (cible > 95 % des trajets) |
| T10 | `batch_analytics.py` : gold `station_hourly_profile`, `daily_summary`, `top_routes`, `hourly_usage` | B | T08 | 1,5 j | Parquet gold dans `/bikeflow/gold/` |
| T13 | `batch_to_cassandra.py` : écriture gold → Cassandra (connecteur 3.5.1) | B | T04, T10 | 0,5 j | Requêtes du tableau de bord OK dans `cqlsh` |
| T17 | `stream_status.py` : Kafka → parsing → jointure `station_information` → `fill_ratio`, `is_empty`, `is_full` | A | T15, T05 | 1,5 j | Sortie console correcte, latence < 2 min |
| T18 | Sinks `foreachBatch` : upsert `station_status_live`, `station_status_history` (TTL), archive Parquet `/bikeflow/bronze/gbfs/` ; checkpoint | A | T17, T04 | 1 j | Test de panne : arrêt 5 min, relance, pas de trou |
| T20 | Tableau de bord MVP : API FastAPI et carte React + MapLibre en direct (couleur = `fill_ratio`), rafraîchissement 30 s | A | T18 | 1 j | Carte visible sur `localhost:8000` |
| T21 | **Checkpoint MVP** : tout tourne sur le Mac de bout en bout, revue croisée du code | A+B | T13, T20 | 0,5 j | Démo interne de 5 min enregistrée |

### Semaine 3 — Analyses avancées et ML (28 déc. → 3 janv.)

| ID | Tâche | Resp. | Dépend de | Charge | Livrable / critère de fin |
|----|-------|-------|-----------|--------|---------------------------|
| T11 | Analyses : heures de pointe, member vs casual, e-bikes (évolution 2024 → 2026), graphiques du rapport | B | T10 | 1 j | Notebook + 6 à 8 graphiques |
| T12 | `ingest_weather.py` (Open-Meteo archive horaire) + jointure + analyse de l'effet météo | B | T08 | 1 j | Colonnes météo dans `daily_summary` ; graphique trajets vs pluie / température |
| T14 | `benchmark_pandas_spark.py` : même agrégation sur 1 / 3 / 6 / 12 / 35 mois, temps et mémoire | B | T08 | 1 j | Tableau et courbe ; point d'échec de Pandas identifié ; `benchmark_results` |
| T19 | Alertes : fenêtre 15 min + watermark, stations vides ou pleines durablement, enrichies par `station_hourly_profile` | A | T18, T13 | 1,5 j | `station_alerts` alimentée ; alerte réelle observée à une heure de pointe |
| T22 | `build_snapshot_dataset.py` : snapshots GBFS → variables (lags 10/20/30 min, heure, capacité, profil) + label à t + 30 min | A | T18 (≥ 10 j de collecte) | 1,5 j | Jeu de données Parquet `/bikeflow/silver/snapshots_features/` + distribution des classes |
| T23 | `train_netflow.py` : modèle 1 (GBT vs régression linéaire vs baseline du profil), découpage temporel | B | T10, T12 | 1,5 j | MAE / RMSE / R² vs baseline ; modèle dans HDFS ; `net_flow_forecast` |
| T24 | `train_empty_full.py` : modèle 2 (GBT ou RF multiclasse, pondération des classes) vs persistance | B | T22 | 1,5 j | Rappel, F1, PR-AUC des classes `vide` et `pleine` ; `PipelineModel` dans HDFS |

### Semaine 4 — Intégration, rapport et démo (4 → 10 janv.)

| ID | Tâche | Resp. | Dépend de | Charge | Livrable / critère de fin |
|----|-------|-------|-----------|--------|---------------------------|
| T25 | Intégration du modèle 2 dans `stream_status.py` : chargement du `PipelineModel`, scoring à chaque micro-batch → `station_predictions` | A | T24, T19 | 1 j | Prédictions mises à jour chaque minute ; latence toujours < 2 min |
| T26 | Tableau de bord complet : pages Alertes et prédictions, Analyses historiques, Big Data (benchmark + métriques) | A | T25, T11, T14 | 1,5 j | 4 pages fonctionnelles ; aucune requête avec `ALLOW FILTERING` |
| T27 | Rapport : A rédige temps réel, Cassandra, tableau de bord ; B rédige data lake, batch, ML, benchmark ; introduction et conclusion en commun | A+B | T26 | 2 j (1 + 1) | PDF du rapport |
| T28 | Slides, scénario de démo, **2 répétitions** chronométrées, README final, plan B (captures vidéo si le réseau tombe) | A+B | T26 | 1,5 j (0,75 + 0,75) | Démo répétée ; un clone neuf relance le MVP |

## 3. Bilan de charge

| | A | B | Commun |
|---|---|---|---|
| Tâches pilotées | T01, T02, T15, T16, T17, T18, T19, T20, T22, T25, T26 | T03, T06, T07, T08, T09, T10, T11, T12, T13, T14, T23, T24 | T04, T05, T21, T27, T28 |
| Charge propre | ≈ 12,5 j | ≈ 13 j | ≈ 3 j chacun |
| Total par personne | **≈ 15,5 j** | **≈ 16 j** | |

Sur 4 semaines de 5 jours utiles (20 j), moins les fêtes, il reste environ 2 à 4 jours de marge par personne pour les imprévus et les bonus.

## 4. Chemin critique

```
T02 ─► T15 ─► T17 ─► T18 ─► (≥ 10 j de collecte) ─► T22 ─► T24 ─► T25 ─► T26 ─► T28
         └─ le producteur doit tourner dès la fin de S1
T02 ─► T06 ─► T08 ─► T10 ─► T13 ─► T19 (alertes enrichies)
```

Les deux points les plus risqués :

1. **Le démarrage tardif du producteur GBFS.** Chaque jour perdu réduit d'autant le jeu de données du modèle 2.
2. **T24 → T25.** Le modèle 2 doit être prêt au début de S4. Si ce n'est pas le cas, A intègre une version simple (régression logistique) et la remplace ensuite.

## 5. Rituels de l'équipe

- **Point quotidien** de 10 min : fait, à faire, bloquant.
- **Branches** : `feat/<tâche>` puis merge request relue par l'autre étudiant. Messages de commit avec l'ID de la tâche (`T08: ...`).
- **Revue croisée** : A relit au moins une tâche batch par semaine et B au moins une tâche streaming, pour que chacun puisse tout expliquer à l'oral.
- **Fin de semaine** : démo interne de ce qui tourne sur le Mac et mise à jour de ce plan (statut des tâches).

## 6. Suivi

| ID | Statut | Notes |
|----|--------|-------|
| T01 → T28 | à faire | Mettre à jour chaque vendredi |
