# Lakehouse IDF Mobilités — Data Platform

**Mastère Data Engineering & IA — EFREI Paris 2025-2026**  
Projet réalisé par **Salma** et **Jason Mampouya**

---

## Problématique Business

> **Comment prédire la fréquentation des stations de transport en commun en Île-de-France à J+1 pour anticiper les saturations et optimiser le déploiement de l'offre de transport ?**

En tant que Data Engineers chez Île-de-France Mobilités (IDFM), on construit une plateforme de données complète permettant de :
- Détecter les stations saturées en temps réel
- Mesurer l'impact des incidents sur la fréquentation
- Prédire la fréquentation du lendemain par station et par heure
- Optimiser le déploiement des rames supplémentaires

---

## Architecture Médaillon (Lakehouse)

```
Sources Open Data (CSV + JSON)
          │
          ▼
┌─────────────────────┐
│     feeder.py       │  spark-submit
│  Couche RAW/Bronze  │──────────────► HDFS /lakehouse/raw
│  Parquet partitionné│               (year/month/day)
└─────────────────────┘
          │
          ▼
┌─────────────────────┐
│    processor.py     │  spark-submit
│  Couche SILVER      │──────────────► HDFS /lakehouse/silver
│  - 6 règles valid.  │               + Hive (silver_db)
│  - Jointure         │
│  - Agrégations      │
│  - Window functions │
│  - cache/persist    │
└─────────────────────┘
          │
          ▼
┌─────────────────────┐
│    datamart.py      │  spark-submit
│  Couche GOLD        │──────────────► PostgreSQL
│  - DM1 : Stations   │               dm_frequentation_station
│  - DM2 : Réseaux    │               dm_performance_reseau
│  - DM3 : Incidents  │               dm_incidents_impact
└─────────────────────┘
          │
          ▼
┌──────────────┐    ┌──────────────────────┐
│   api.py     │    │   dashboard.html     │
│  Flask + JWT │───►│  4 graphiques        │
│  Pagination  │    │  Chart.js            │
└──────────────┘    └──────────────────────┘
```

---

## Sources de Données

| Source | Type | Format | Volume |
|--------|------|--------|--------|
| Validations IDFM (stations ferré) | Structuré | CSV (`;`) | ~153 900 lignes |
| Incidents GTFS-RT | Semi-structuré | JSON imbriqué | ~133 enregistrements |

Inspirées de :
- [data.iledefrance-mobilites.fr](https://data.iledefrance-mobilites.fr) — validations réseau ferré
- Format GTFS-Realtime — standard international perturbations transport

---

## Stack Technique

| Outil | Version | Rôle |
|-------|---------|------|
| Apache Spark | 3.5.0 | Traitement distribué |
| Hadoop HDFS | 3.2.1 | Stockage distribué |
| YARN | 3.2.1 | Gestionnaire de ressources |
| Hive | 3.x | Data Warehouse (couche Silver) |
| PostgreSQL | 15 | Datamarts (couche Gold) |
| Flask | 3.0.3 | API REST |
| Docker | 28+ | Orchestration conteneurs |
| Python | 3.11 | Langage principal |

---

## Structure du Projet

```
lakehouse_project/
├── spark_apps/
│   ├── feeder.py          # Ingestion → couche RAW
│   ├── processor.py       # Nettoyage + enrichissement → Silver
│   ├── datamart.py        # Construction datamarts → Gold
│   └── generate_data.py   # Générateur de données sources
├── api/
│   └── api.py             # API REST Flask + JWT
├── dashboard/
│   └── dashboard.html     # Dashboard visualisation
├── sql/
│   └── init.sql           # Création tables PostgreSQL
├── data/
│   └── sources/           # Données sources (non versionnées)
├── logs/                  # Logs d'exécution Spark
├── docker-compose.yml     # Stack complète Docker
├── hadoop.env             # Configuration Hadoop/YARN
├── run_pipeline.ps1       # Script d'exécution Windows
└── requirements.txt       # Dépendances Python
```

---

## Installation et Lancement

### Prérequis
- Docker Desktop installé et démarré
- Python 3.11+
- Git

### 1. Cloner le projet
```bash
git clone https://github.com/SalmaDev-alt/lakehouse-idf-mobilites.git
cd lakehouse-idf-mobilites
```

### 2. Démarrer le cluster Docker
```bash
docker-compose up -d
```
Attendre environ 2 minutes que tous les conteneurs démarrent, puis vérifier :
```bash
docker ps
```
Les conteneurs suivants doivent être en statut Up : namenode, datanode, resourcemanager, nodemanager, spark-master, spark-worker, spark-history, postgres, idf_api.

### 3. Générer les données sources
```bash
python spark_apps/generate_data.py --out-dir data/sources --nb-days 180
```

### 4. Copier les données dans HDFS
```bash
docker cp data/sources/validations_idfm.csv namenode:/tmp/validations_idfm.csv
docker cp data/sources/incidents_gtfs.json namenode:/tmp/incidents_gtfs.json
docker exec namenode hdfs dfs -mkdir -p /lakehouse/raw
docker exec namenode hdfs dfs -mkdir -p /lakehouse/silver
docker exec namenode hdfs dfs -mkdir -p /spark-logs
docker exec namenode hdfs dfs -chmod -R 777 /lakehouse
docker exec namenode hdfs dfs -put /tmp/validations_idfm.csv /lakehouse/raw/validations_idfm.csv
docker exec namenode hdfs dfs -put /tmp/incidents_gtfs.json /lakehouse/raw/incidents_gtfs.json
```

### 5. Lancer le pipeline Spark dans l'ordre

Feeder — Ingestion couche RAW :
```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --name IDF_Feeder /opt/spark_apps/feeder.py --input-csv hdfs://namenode:9000/lakehouse/raw/validations_idfm.csv --input-json hdfs://namenode:9000/lakehouse/raw/incidents_gtfs.json --output-path hdfs://namenode:9000/lakehouse/raw --log-file /opt/spark_apps/logs/feeder.log
```

Processor — Couche Silver :
```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --name IDF_Processor /opt/spark_apps/processor.py --raw-path hdfs://namenode:9000/lakehouse/raw --silver-path hdfs://namenode:9000/lakehouse/silver --hive-db silver_db --log-file /opt/spark_apps/logs/processor.log --partition-date 2026-04-28
```

Datamart — Couche Gold :
```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --deploy-mode client --name IDF_Datamart /opt/spark_apps/datamart.py --silver-path hdfs://namenode:9000/lakehouse/silver --hive-db silver_db --jdbc-url jdbc:postgresql://postgres:5432/datamarts --db-user admin --db-password admin2024! --log-file /opt/spark_apps/logs/datamart.log
```

### 6. Ouvrir le dashboard
Ouvrir `dashboard/dashboard.html` dans Chrome.
Login : `admin` / `admin2024!`

---

## Interfaces de Monitoring

| Interface | URL | Description |
|-----------|-----|-------------|
| HDFS NameNode | http://localhost:9870 | État du stockage HDFS |
| YARN ResourceManager | http://localhost:8088 | Jobs YARN en cours |
| YARN NodeManager | http://localhost:8042 | État des noeuds |
| Spark Master UI | http://localhost:8080 | Workers Spark |
| Spark History UI | http://localhost:18080 | Historique des jobs |
| API Health | http://localhost:5000/health | État de l'API |

---

## Endpoints API

| Méthode | Endpoint | Description |
|---------|----------|-------------|
| POST | `/auth/login` | Obtenir un token JWT |
| GET | `/api/v1/frequentation` | Fréquentation par station |
| GET | `/api/v1/performance-reseau` | KPIs par réseau |
| GET | `/api/v1/incidents-impact` | Impact des incidents |
| GET | `/api/v1/stats/summary` | KPIs globaux |
| GET | `/health` | Health check |

Exemple d'appel :
```bash
# 1. Login
curl -X POST http://localhost:5000/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username": "admin", "password": "admin2024!"}'

# 2. Utiliser le token
curl http://localhost:5000/api/v1/frequentation?page=1&per_page=10 \
  -H "Authorization: Bearer VOTRE_TOKEN"
```

---

## Règles de Validation (processor.py)

| N | Règle | Description |
|---|-------|-------------|
| 1 | station_id non null | Supprime les lignes sans identifiant station |
| 2 | nb_validations valide | Entre 1 et 499 999 |
| 3 | date non future | La date ne peut pas dépasser aujourd'hui |
| 4 | heure valide | Entre 0 et 23 |
| 5 | réseau connu | METRO, RER, BUS, TRAM ou TRANSILIEN |
| 6 | dédoublonnage | Sur (station_id, date, heure, reseau) |

---

## Window Functions (processor.py)

| Fonction | Partition | Description |
|----------|-----------|-------------|
| `rank()` | réseau + date | Rang station par fréquentation dans son réseau |
| `avg()` mobile | station_id | Moyenne mobile sur 7 jours |
| `sum()` cumulatif | réseau + mois | Cumul validations dans le mois |
| `sum()` % réseau | réseau + date | Part de trafic du réseau ce jour |

---

## Arrêter le cluster

```bash
docker-compose down
```

Pour supprimer aussi les volumes (données HDFS) :
```bash
docker-compose down -v
```
