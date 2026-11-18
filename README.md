# ScyllaDB IoT Pulse — PoC Télémétrie & Alerting Temps Réel (Python + Docker)

Une preuve de concept (PoC) complète démontrant les forces architecturales de **ScyllaDB** avec **Python (FastAPI + `scylla-driver`)** autour d'un cas d'usage industriel réel : **l'ingestion de séries temporelles IoT à haut débit, l'expiration automatique (TTL + TWCS), les compteurs atomiques distribués et la détection d'anomalies en temps réel**.

---

## Pourquoi ce PoC met en valeur ScyllaDB ?

1. **Modélisation Time-Series anti-"Hot Partition"** (`sensor_telemetry`) :
   - Clé de partition composite `((device_id, bucket_date))` pour répartir uniformément les données sur les shards CPU de ScyllaDB tout en évitant les partitions infinies.
   - Clé de clustering `recorded_at DESC` permettant de récupérer les $N$ dernières mesures en une seule lecture séquentielle ultra-rapide sans tri en mémoire.
2. **Compaction Temporelle (`TimeWindowCompactionStrategy` - TWCS) & `TTL` natif** :
   - Chaque mesure est insérée avec `USING TTL ?`.
   - L'interface affiche en direct le décompte `TTL(temperature)` renvoyé par ScyllaDB jusqu'à l'éviction automatique de la ligne.
3. **Compteurs Atomiques Distribués sans verrou (`device_counters`)** :
   - Utilisation du type natif CQL `counter` (`UPDATE device_counters SET total_readings = total_readings + 1`) pour agréger les totaux en temps réel sans lecture préalable.
4. **Driver Python Shard-Aware & Exécution Concurrente (`execute_concurrent_with_args`)** :
   - Requêtes préparées (`session.prepare(...)`) + benchmark de stress intégré permettant d'injecter **500 à 5 000 écritures CQL en parallèle** en quelques millisecondes depuis l'interface Web.

---

## Architecture du Projet

```text
scylla/
├── docker-compose.yml       # Orchestration ScyllaDB 5.4 (optimisé Docker) + API Web FastAPI
├── Dockerfile               # Image Python 3.11 légère avec scylla-driver
├── requirements.txt         # Dépendances Python (FastAPI, Uvicorn, scylla-driver)
├── README.md                # Documentation du PoC
└── app/
    ├── main.py              # Routes API REST + cycle de vie FastAPI
    ├── database.py          # Connexion ScyllaDB, schéma CQL, Prepared Statements, Benchmark
    ├── simulator.py         # Générateur asynchrone de télémétrie IoT & anomalies en continu
    ├── models.py            # Schémas de validation Pydantic
    └── static/
        └── index.html       # Dashboard temps réel (Tailwind CSS + Chart.js)
```

---

## Démarrage Rapide (1 commande)

Assurez-vous que **Docker Desktop** (ou Docker Engine) est lancé, puis exécutez :

```bash
docker compose up --build -d
```

> **Note sur le premier démarrage** : ScyllaDB effectue un auto-tuning I/O au démarrage (~20 à 30 secondes). Le conteneur `web` attend automatiquement que le healthcheck `cqlsh` de ScyllaDB soit `healthy` avant de créer le keyspace `iot_poc`, les 4 tables CQL et les capteurs de démonstration.

Pour suivre les logs en direct :
```bash
docker compose logs -f
```

---

## Accès à l'Application

- **Dashboard Web Temps Réel** : http://localhost:8000
- **Documentation API interactive (Swagger UI)** : http://localhost:8000/docs
- **Port CQL ScyllaDB** : `localhost:9042` (et port shard-aware `19042`)

---

## Scénarios de Démonstration (PoC)

1. **Streaming Temps Réel & Détection d'Alertes** :
   - Dès l'ouverture sur http://localhost:8000, le simulateur en tâche de fond génère des mesures toutes les 2 secondes sur 4 capteurs industriels (Paris, Lyon, Marseille, Lille).
   - Vous pouvez mettre en pause ou reprendre le simulateur via le bouton **"Simulateur Live: ACTIF"** en haut à droite.
2. **Stress-Test d'Ingestion Concurrente (`execute_concurrent_with_args`)** :
   - Dans le panneau **"Stress-Test Concurrent ScyllaDB"**, cliquez sur **⚡ 500 pts**, **🚀 2 000 pts** ou **🔥 5 000 pts**.
   - Observez le débit réel en `ops/sec` ainsi que la latence moyenne et `p95` en millisecondes.
3. **Test d'Expiration Automatique (`USING TTL`)** :
   - Dans le panneau **"Injection Manuelle & Test TTL"**, choisissez `30s (Expiration rapide)` et envoyez une température de `95.0 °C`.
   -1. Une alerte critique apparaît immédiatement dans l'onglet **Flux d'Alertes**.
   -2. Dans l'onglet **Lignes CQL & Décompte TTL Live**, observez la colonne `TTL Restant ScyllaDB` décompter (`⏳ 28s`, `⏳ 26s`...) jusqu'à disparition automatique de la ligne au bout de 30 secondes.
4. **Inspection directe dans ScyllaDB via `cqlsh`** :
   ```bash
   docker exec -it scylla-poc-node cqlsh -e "USE iot_poc; SELECT * FROM device_counters;"
   docker exec -it scylla-poc-node nodetool status
   ```
