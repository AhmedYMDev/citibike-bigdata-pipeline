# Description des données — BikeFlow NYC

> Période retenue : **janvier 2024 → novembre 2026** (35 mois).
> Chiffres relevés le **13 décembre 2026** directement sur les sources : liste du bucket S3, répertoire interne de chaque zip lu à distance, comptage exact des lignes pour les mois suspects, et snapshot GBFS du jour.

---

## 1. Vue d'ensemble des sources

| Source | Contenu | Format | Fréquence | Accès | Usage dans le projet |
|--------|---------|--------|-----------|-------|----------------------|
| Trajets Citi Bike | Une ligne par trajet | CSV dans un zip, un zip par mois | Mensuelle (publiée vers le 5 du mois suivant) | `https://s3.amazonaws.com/tripdata/AAAAMM-citibike-tripdata.zip` | Batch, analyses, modèle 1 |
| GBFS 2.3 — index | Liste des sous-flux | JSON | `ttl` = 60 s | `https://gbfs.citibikenyc.com/gbfs/2.3/gbfs.json` | Découverte des URLs |
| GBFS — `station_information` | Référentiel des stations | JSON | Change rarement | URL lue dans l'index | Jointures, carte |
| GBFS — `station_status` | État de chaque station | JSON | Toutes les 60 s | URL lue dans l'index | Streaming, modèle 2 |
| Open-Meteo | Météo horaire de NYC | JSON | Horaire | `archive-api.open-meteo.com` (historique), `api.open-meteo.com` (actuel) | Effet météo, variables des modèles |

Les trois sources sont publiques et gratuites, sans compte ni clé d'API.

---

## 2. Historique des trajets (2024 → 2026)

### 2.1 Volume global

| Indicateur | Valeur |
|------------|--------|
| Fichiers zip | **35** (un par mois, de 202401 à 202611) |
| Fichiers CSV dans les zips | **149** (2 à 6 par mois) |
| Taille compressée (à télécharger) | **24,4 Go** |
| Taille CSV décompressée | **26,2 Go** |
| Nombre de trajets | **≈ 134,1 millions** (3 mois comptés exactement, les autres estimés à ± 0,5 % ; voir 2.3) |
| Taille moyenne d'une ligne | ≈ 195 octets |
| Schéma | Identique sur les 35 mois : 13 colonnes |

Par année :

| Année | Mois | Zip | CSV | Trajets (≈) |
|-------|------|-----|-----|-------------|
| 2024 | 12 | 8,66 Go | 8,66 Go | 44,3 M |
| 2025 | 12 | 8,93 Go | 8,93 Go | 45,8 M |
| 2026 | 11 (janv. → nov.) | 6,82 Go | 8,60 Go | 44,0 M |
| **Total** | **35** | **24,4 Go** | **26,2 Go** | **≈ 134,1 M** |

Sur la même période janvier → novembre, 2026 (44,0 M) est légèrement au-dessus de 2025 (43,7 M), soit environ +0,7 %.

> Pourquoi le zip 2026 est plus petit que le CSV : presque tous les zips sont **stockés sans compression** (rapport 1:1). Seuls avril, octobre et novembre 2026 sont **réellement compressés** (rapport 3 à 4,6). Voir 2.4.

### 2.2 Schéma des colonnes

| # | Colonne | Type à imposer dans Spark | Exemple | Description | Points d'attention |
|---|---------|---------------------------|---------|-------------|--------------------|
| 1 | `ride_id` | `string` | `F29629035B8BAAB2` / `2506859557764627159` | Identifiant unique du trajet | **Change de format en octobre 2026** : 16 caractères hexadécimaux avant, entier de 19 chiffres après. Toujours lire en chaîne. |
| 2 | `rideable_type` | `string` | `classic_bike`, `electric_bike` | Type de vélo | 2 valeurs sur la période |
| 3 | `started_at` | `timestamp` | `2026-03-15 12:13:34.479` | Début du trajet, heure locale de New York | Millisecondes ; pas de fuseau dans la valeur (America/New_York, avec changements d'heure) |
| 4 | `ended_at` | `timestamp` | `2026-03-15 12:17:05.525` | Fin du trajet | Peut dépasser minuit ; quelques durées aberrantes |
| 5 | `start_station_name` | `string` | `W 15 St & 6 Ave` | Nom de la station de départ | Peut contenir des virgules (champ entre guillemets) : utiliser le lecteur CSV de Spark, pas un `split(',')` |
| 6 | `start_station_id` | `string` | `5989.02` | ID court de la station | **Ne jamais lire en nombre** (`6560.10` deviendrait `6560.1`). Correspond au `short_name` GBFS. Parfois vide. |
| 7 | `end_station_name` | `string` | `E 10 St & 5 Ave` | Nom de la station d'arrivée | Vide si le vélo n'a pas été rendu en station |
| 8 | `end_station_id` | `string` | `5872.08` | ID court de la station d'arrivée | Idem |
| 9 | `start_lat` | `double` | `40.738046142482766` | Latitude du départ | Précision variable : 2 à 15 décimales |
| 10 | `start_lng` | `double` | `-73.99642959237099` | Longitude du départ | |
| 11 | `end_lat` | `double` | `40.73331967` | Latitude de l'arrivée | Peut être vide |
| 12 | `end_lng` | `double` | `-73.99510132` | Longitude de l'arrivée | Peut être vide |
| 13 | `member_casual` | `string` | `member`, `casual` | Abonné annuel ou usager occasionnel | 2 valeurs |

Ce que Citi Bike retire déjà avant publication : les trajets du personnel, les trajets de test et les trajets de moins de 60 secondes. L'ancien schéma (`tripduration`, `bikeid`, `gender`, `birth year`) n'apparaît dans **aucun** fichier de la période.

### 2.3 Volume mois par mois

« CSV » = nombre de fichiers CSV dans le zip. Les trajets sont **exacts** (✔) pour les mois comptés ligne par ligne, et **estimés** ailleurs. L'estimation est fiable car Citi Bike découpe les mois en fichiers de 1 000 000 lignes exactement : estimation = (nombre de fichiers − 1) × 1 M + taille du dernier fichier ÷ taille moyenne d'une ligne.

| Mois | Zip (Mo) | CSV | CSV (Mo) | Trajets |
|------|---------:|----:|---------:|--------:|
| 2024-01 | 369 | 2 | 369 | 1 888 876 |
| 2024-02 | 415 | 3 | 415 | 2 120 979 |
| 2024-03 | 521 | 3 | 521 | 2 664 313 |
| 2024-04 | 630 | 4 | 630 | 3 216 975 |
| 2024-05 | 809 | 5 | 809 | 4 132 375 |
| 2024-06 | 936 | 5 | 936 | 4 785 069 |
| 2024-07 | 923 | 5 | 923 | 4 719 773 |
| 2024-08 | 900 | 5 | 900 | 4 602 933 |
| 2024-09 | 977 | 5 | 977 | 4 995 316 |
| 2024-10 | 1 007 | 6 | 1 007 | 5 149 918 |
| 2024-11 | 724 | 4 | 724 | 3 711 449 |
| 2024-12 | 451 | 3 | 451 | 2 312 041 |
| 2025-01 | 414 | 3 | 414 | 2 124 151 |
| 2025-02 | 396 | 3 | 396 | 2 031 095 |
| 2025-03 | 618 | 4 | 618 | 3 168 334 |
| 2025-04 | 727 | 4 | 727 | 3 724 993 |
| 2025-05 | 844 | 5 | 844 | 4 325 895 |
| 2025-06 | 929 | 5 | 929 | 4 755 357 |
| 2025-07 | 974 | 5 | 974 | 4 991 475 |
| 2025-08 | 1 000 | 6 | 1 000 | 5 123 143 |
| 2025-09 | 1 032 | 6 | 1 032 | 5 287 289 |
| 2025-10 | 924 | 5 | 924 | 4 732 128 |
| 2025-11 | 667 | 4 | 667 | 3 417 607 |
| 2025-12 | 408 | 3 | 408 | 2 091 538 |
| 2026-01 | 354 | 2 | 354 | 1 815 962 |
| 2026-02 | 238 | 2 | 238 | 1 219 595 |
| 2026-03 | 575 | 3 | 575 | 2 964 561 |
| **2026-04** | **165** | **4** | **754** | **3 860 371 ✔** |
| 2026-05 | 917 | 5 | 917 | 4 696 790 |
| 2026-06 | 1 051 | 6 | 1 051 | 5 385 543 |
| 2026-07 | 974 | 5 | 974 | 4 995 765 |
| 2026-08 | 1 024 | 6 | 1 024 | 5 247 253 |
| 2026-09 | 972 | 5 | 972 | 4 986 351 |
| **2026-10** | **315** | **4** | **1 007** | **5 088 365 ✔** |
| **2026-11** | **233** | **4** | **737** | **3 729 718 ✔** |

**Saisonnalité.** Le minimum est en janvier-février (1,2 à 2,1 M trajets), le maximum de juin à octobre (4,7 à 5,4 M), soit un rapport d'environ 1 à 4. Le record est juin 2026 (≈ 5,39 M) et le creux février 2026 (≈ 1,22 M). Il faudra en tenir compte dans le modèle 1 (variable mois) et dans le benchmark : un « mois » ne représente pas toujours le même volume.

### 2.4 Vérification des mois suspects : avril, octobre et novembre 2026

Ces trois mois **ne sont pas incomplets**. Ils semblaient l'être parce que leur zip est beaucoup plus petit que les autres (165, 315 et 233 Mo contre 900 à 1 050 Mo en saison). L'explication est un **changement d'empaquetage** chez Citi Bike, pas une perte de données :

| | Mois « standards » | Avril, octobre, novembre 2026 |
|---|---|---|
| Compression du zip | Aucune (fichiers stockés, rapport 1:1) | Deflate (rapport 3,2 à 4,6) |
| Nommage des CSV | `AAAAMM-citibike-tripdata_N.csv` | `AAAAMM-citibike-tripdata-partN.csv` |
| Découpage | Fichiers de 1 000 000 lignes + 1 fichier reste | 4 parts de taille quasi égale |
| Format de `ride_id` | 16 caractères hexadécimaux | Hexadécimal en avril ; **entier de 19 chiffres** en octobre et novembre |

Résultats du comptage exact (lecture intégrale des CSV) :

| Mois | Zip | CSV (4 parts) | Trajets exacts | Jours couverts | Même mois en 2025 |
|------|----:|--------------:|---------------:|---------------:|------------------:|
| Avril 2026 | 165 Mo | 754 Mo | **3 860 371** | 30 / 30 | ≈ 3,72 M |
| Octobre 2026 | 315 Mo | 1 007 Mo | **5 088 365** | 31 / 31 | ≈ 4,73 M |
| Novembre 2026 | 233 Mo | 737 Mo | **3 729 718** | 30 / 30 | ≈ 3,42 M |

Les trois mois couvrent tous leurs jours et dépassent même le volume du même mois de 2025 : ils sont **complets**.

**Conséquences pour le pipeline :**

1. Lire tous les fichiers `*.csv` d'un zip quel que soit leur nom (motif `*citibike-tripdata*.csv`).
2. Ne jamais estimer le volume d'un mois à partir de la taille du zip : contrôler le **nombre de lignes** dans le manifeste (T06 / T07).
3. Garder `ride_id` en chaîne. Le dédoublonnage par `ride_id` reste valable, car les deux formats ne se chevauchent pas.
4. Ajouter un contrôle « nombre de jours distincts par mois » : un mois incomplet se verrait d'abord par des jours manquants.

### 2.5 Points de qualité à traiter dans `clean_trips.py`

| Problème | Règle silver |
|----------|--------------|
| Doublons de `ride_id` | `dropDuplicates(["ride_id"])` |
| Durée ≤ 0 ou > 24 h | Rejet, compté dans la table qualité |
| Station de départ vide | Rejet pour les analyses par station ; conservé pour les totaux journaliers |
| Station d'arrivée ou coordonnées d'arrivée vides | Conservé, `distance_km` = null |
| Coordonnées hors de la zone NYC | Rejet (lat 40,4–41,0 ; lon −74,3 à −73,6) |
| IDs de station lus en nombre | Interdit : schéma explicite en `string` |
| Heure d'été / d'hiver | Les timestamps sont en heure locale. Les heures dérivées (`hour`) sont donc en heure locale : c'est ce que l'on veut pour les profils de demande. |
| Stations renommées ou déplacées en 3 ans | Jointure sur `short_name` ; les IDs historiques sans correspondance actuelle sont listés (T09) |

### 2.6 Colonnes dérivées (zone silver)

| Colonne | Calcul |
|---------|--------|
| `duration_min` | `(unix_timestamp(ended_at) − unix_timestamp(started_at)) / 60` |
| `distance_km` | Haversine entre (start_lat, start_lng) et (end_lat, end_lng), avec les fonctions SQL `sin`, `cos`, `asin`, `sqrt` (sans UDF) |
| `date`, `year`, `month`, `hour`, `weekday` | Extraits de `started_at` |
| `is_weekend` | `weekday ∈ {samedi, dimanche}` |
| `is_holiday` | Jointure avec une petite table des jours fériés américains et new-yorkais 2024–2026 |

---

## 3. Flux temps réel GBFS 2.3

### 3.1 Index `gbfs.json`

- `version` = 2.3, `ttl` = 60 s.
- Les sous-flux sont hébergés sur `gbfs.lyft.com/gbfs/2.3/bkn/en/…`. Le producteur lit les URLs dans l'index, il ne les code jamais en dur.
- Sous-flux disponibles : `system_information`, `station_information`, `station_status`, `free_bike_status`, `system_hours`, `system_calendar`, `system_regions`, `system_pricing_plans`, `system_alerts`, `gbfs_versions`, `vehicle_types`.
- Utilisés dans le projet : `station_information`, `station_status` et `system_regions`.

### 3.2 `station_information` (référentiel)

| Champ | Type | Exemple | Rôle |
|-------|------|---------|------|
| `station_id` | string (UUID) | `66dc292c-0aca-11e7-82f6-3863bb44ef7c` | Clé du flux temps réel |
| `short_name` | string | `6560.01` | **Clé de jointure avec les trajets** (`start_station_id`) |
| `name` | string | `Broadway & W 41 St` | Libellé |
| `lat`, `lon` | double | `40.75513557`, `-73.98658032` | Carte |
| `capacity` | int | `55` | Calcul de `fill_ratio` |
| `region_id` | string | `71` | Quartier (via `system_regions`) |
| `is_charging` | bool | `false` | Station avec recharge électrique |
| `rental_uris` | objet | liens de l'application | Non utilisé |

Snapshot du 13/12/2026 :

- **2 521 stations** : 2 403 à New York (NYC District), 78 à Jersey City, 28 à Hoboken, 12 sans région.
- Capacité de 0 à 123 places, médiane 23, **75 507 places au total**.

Les stations de Jersey City et Hoboken apparaissent dans le flux temps réel mais pas dans les fichiers de trajets NYC retenus. Les filtrer sur la carte, ou les garder sans profil historique.

### 3.3 `station_status` (état toutes les 60 s)

| Champ | Type | Rôle |
|-------|------|------|
| `station_id` | string (UUID) | Clé (clé du message Kafka) |
| `num_bikes_available` | int | Vélos disponibles (classiques + électriques) |
| `num_ebikes_available` | int | Dont électriques |
| `num_bikes_disabled` | int | Vélos hors service |
| `num_docks_available` | int | Places libres |
| `num_docks_disabled` | int | Places hors service |
| `is_installed`, `is_renting`, `is_returning` | int 0/1 | Station active. Ne garder que `is_installed = 1` pour les indicateurs. |
| `last_reported` | int (epoch s) | Horodatage de la station. Une valeur comme `86400` = station inactive. |
| `vehicle_types_available` | tableau `{vehicle_type_id, count}` | Détail par type de vélo |
| `num_scooters_available`, `num_scooters_unavailable` | int | Non utilisés (toujours 0 à NYC) |

Snapshot du 13/12/2026 : 2 484 stations installées, **266 vides** (0 vélo), **173 pleines** (0 place), 20 n'acceptent pas de location ; 30 921 vélos disponibles dont 12 839 électriques.

**Définitions retenues :**

- `fill_ratio = num_bikes_available / (num_bikes_available + num_docks_available)` (null si le dénominateur vaut 0) ;
- `is_empty = num_bikes_available = 0` ;
- `is_full = num_docks_available = 0`.

### 3.4 Volumétrie du flux

| Indicateur | Valeur |
|------------|--------|
| Taille d'un snapshot `station_status` | ≈ 1,08 Mo de JSON (≈ 430 octets par station) |
| Messages Kafka (1 par station) | ≈ 2 520 par minute, ≈ 3,6 M par jour |
| JSON brut par jour | ≈ 1,5 Go → compression zstd ; rétention Kafka de 30 j, pour garder toute la collecte avant l'archivage HDFS (T18) |
| Archive HDFS en Parquet (bronze/gbfs) | Une petite fraction du JSON (colonnes répétitives, très compressibles) |
| Jeu de données du modèle 2 | ≈ 3,6 M lignes par jour de collecte, donc ≈ 50 M lignes pour 2 semaines |

---

## 4. Météo — Open-Meteo

| Élément | Valeur |
|---------|--------|
| Historique | `https://archive-api.open-meteo.com/v1/archive` |
| Temps réel / prévision | `https://api.open-meteo.com/v1/forecast` |
| Point | Lat 40.7128, lon −74.006 (Manhattan). L'API renvoie la maille la plus proche (40.74, −74.04). |
| Fuseau | `timezone=America/New_York`, comme les trajets |
| Période | 2024-01-01 → 2026-11-30, au pas horaire (≈ 25 500 lignes) |
| Variables | `temperature_2m` (°C), `precipitation` (mm), `rain` (mm), `snowfall` (cm), `wind_speed_10m` (km/h), `weather_code` (code WMO) |

Testé le 13/12/2026 : l'API répond sans clé, avec les unités ci-dessus.

---

## 5. Organisation dans le data lake HDFS

| Zone | Chemin | Format | Partitionnement | Contenu |
|------|--------|--------|-----------------|---------|
| Bronze | `/bikeflow/bronze/trips/` | CSV d'origine | `year=AAAA/month=MM` | 149 CSV, 26,2 Go |
| Bronze | `/bikeflow/bronze/weather/` | JSON | `year` | Réponses brutes Open-Meteo |
| Bronze | `/bikeflow/bronze/gbfs/` | Parquet (écrit par le streaming) | `date`, `hour` | Snapshots `station_status` |
| Bronze | `/bikeflow/bronze/_manifest/` | CSV | — | Octets, lignes et date d'ingestion par mois |
| Silver | `/bikeflow/silver/trips/` | Parquet Snappy | `year`, `month` | Trajets propres + colonnes dérivées (taille attendue : environ 4 fois moins que le CSV) |
| Silver | `/bikeflow/silver/stations/` | Parquet | — | Référentiel `short_name` ↔ UUID |
| Silver | `/bikeflow/silver/weather_hourly/` | Parquet | `year` | Météo typée |
| Silver | `/bikeflow/silver/snapshots_features/` | Parquet | `date` | Jeu de données du modèle 2 |
| Gold | `/bikeflow/gold/<table>/` | Parquet | selon la table | Agrégats chargés dans Cassandra |
| Modèles | `/bikeflow/models/{netflow,empty_full}/` | `PipelineModel` MLlib | version | Modèles 1 et 2 |

Avec `dfs.replication = 1` (un seul DataNode), il faut compter environ **35 à 40 Go dans HDFS** pour bronze + silver + gold, plus 24,4 Go de zips temporaires si l'on ne les supprime pas après ingestion. D'où la recommandation d'avoir 100 Go libres sur le Mac.
