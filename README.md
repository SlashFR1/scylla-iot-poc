# ScyllaDB IoT Pulse — PoC Télémétrie, Alerting Temps Réel & Tutoriel Interactif

Application Web pédagogique en **Python (FastAPI)** conçue pour démontrer visuellement **pourquoi utiliser ScyllaDB** et **comment modéliser une application IoT temps réel** (séries temporelles, `TTL`, compaction `TWCS`, compteurs atomiques distribués et ingestion concurrente).

> **Support de cours complet** : consultez [document.pdf](./document.pdf) à la racine du projet pour le cours synthétique sur ScyllaDB et l'architecture complète de l'application.

---

## Prérequis obligatoires (Mandatory) & Installation depuis GitHub

### Ce qui est obligatoire sur la machine
- **Python 3.10 ou supérieur** (avec `pip` et `venv` inclus par défaut) — vérifiez avec `python3 --version` (macOS/Linux) ou `python --version` (Windows).
- **Connexion Internet au premier lancement** (uniquement pour télécharger les 3 paquets de `requirements.txt` + charger Tailwind CSS et Chart.js dans le navigateur).
- **Aucun Docker requis** et **aucune base de données externe à installer** : le moteur CQL embarqué (`data/scylla_local.db`) se crée automatiquement au démarrage.

### Dépendances obligatoires (`requirements.txt`)
| Paquet | Version | Rôle |
|---|---|---|
| `fastapi` | `0.115.5` | Serveur Web et API REST asynchrone |
| `uvicorn[standard]` | `0.32.1` | Serveur ASGI pour exécuter FastAPI |
| `pydantic` | `2.10.2` | Validation stricte des schémas JSON |

*(Optionnel : pour brancher l'application sur un vrai cluster ScyllaDB ou ScyllaDB Cloud, utilisez `requirements-scylla.txt` qui ajoute `scylla-driver==3.28.9`.)*

---

## Cloner et lancer le projet

### 1. Récupérer le dépôt GitHub
```bash
git clone https://github.com/SlashFR1/scylla-iot-poc.git
cd scylla-iot-poc
```

### 2. Lancer en 1 commande (recommandé)
- **Sur macOS / Linux :**
  ```bash
  chmod +x run.sh
  ./run.sh
  ```
- **Sur Windows (Invite de commandes / PowerShell) :**
  ```bat
  run.bat
  ```
Le script crée automatiquement `.venv`, installe `requirements.txt` et démarre le serveur sur le port `8000`.

### 3. Lancement manuel (alternatif)
```bash
# macOS / Linux
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000 --reload
```
```powershell
# Windows (PowerShell)
python -m venv .venv
.venv\Scripts\pip install -r requirements.txt
.venv\Scripts\uvicorn app.main:app --host 127.0.0.1 --port 8000 --reload
```

### 4. Accéder aux pages
| Page | URL | Rôle |
|---|---|---|
| **Dashboard Live** | http://127.0.0.1:8000 | Supervision IoT temps réel, stress-test et test TTL |
| **Tutoriel & Architecture** | http://127.0.0.1:8000/tuto | Support interactif pour présenter ScyllaDB aux étudiants |
| **Documentation API** | http://127.0.0.1:8000/docs | Interface Swagger pour tester chaque endpoint REST |

### Dépannage rapide
- **Erreur `Address already in use` (port 8000 déjà occupé)** :
  - macOS / Linux : `lsof -ti:8000 | xargs kill -9`
  - Ou lancez sur un autre port : `.venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8001`
- **Remettre les données à zéro** : supprimez le dossier `data/` puis relancez `./run.sh` (les 4 capteurs de démonstration seront recréés automatiquement).

---

## Guide détaillé de chacune des parties du site

### Page 1 — Dashboard Live (`/`)

Le Dashboard est divisé en **6 zones fonctionnelles**, chacune alimentée par une table ou une fonctionnalité précise de ScyllaDB :

#### 1. Barre de navigation supérieure (Header)
- **Statut du moteur** : Affiche le keyspace actif (`iot_poc`), le mode d'exécution (`Scylla-CQL Local Engine` par défaut, ou `ScyllaDB Cluster` si `SCYLLA_HOSTS` est configuré), le datacenter et le rack.
- **Navigation** : Permet de basculer en 1 clic entre **Dashboard Live** (`/`), **Tutoriel & Architecture** (`/tuto`) et **API Swagger** (`/docs`).
- **Bouton « Simulateur Live : ACTIF / PAUSE »** : Active ou met en pause le générateur asynchrone (`app/simulator.py`) qui simule des relevés de capteurs toutes les 2 secondes avec ~14 % d'anomalies.

#### 2. Bandeau des 4 KPI temps réel (en haut)
- **Total Points (`device_counters`)** : Nombre cumulé d'écritures de télémétrie. Utilise des **compteurs atomiques distribués (`counter`)** au lieu d'un `SELECT COUNT(*)` coûteux.
- **Alertes Seuils Détectées (`sensor_alerts`)** : Total des dépassements de seuils Min/Max enregistrés.
- **Débit Benchmark CQL (`Prepared + Async`)** : Résultat du dernier stress-test en **écritures/seconde (`ops/sec`)**, durée totale et latence `p95`.
- **Noeud ScyllaDB & Capteurs actifs** : Affiche le nombre de capteurs déclarés, le mode actif (`Local` ou version ScyllaDB) et le driver utilisé.

#### 3. Colonne gauche — Contrôles & Injections
- **Flotte de Capteurs IoT (`devices`)** :
  - Liste tous les capteurs industriels (Paris, Lyon, Marseille, Lille + ceux que vous ajoutez) avec leurs seuils Min/Max, leur nombre de points et d'alertes.
  - Cliquer sur un capteur interroge directement sa partition `(device_id, bucket_date)` pour mettre à jour le graphique et le tableau.
  - Bouton **« + Nouveau Capteur »** : Formulaire permettant d'insérer un nouveau capteur dans la table `devices` en direct.
- **Stress-Test Concurrent ScyllaDB (`execute_concurrent`)** :
  - Boutons **500 pts**, **2 000 pts**, **5 000 pts** pour injecter une rafale d'écritures en parallèle sur le capteur sélectionné et mesurer le débit (`ops/sec`), la durée et la latence `p95`.
- **Injection Manuelle & Test TTL (`USING TTL ?`)** :
  - Permet d'envoyer une mesure personnalisée (température, humidité, puissance) avec une durée de vie choisie (`30s`, `60s`, `300s`, `1h`, `24h`).
  - Idéal en démonstration pour déclencher une alerte immédiate (ex. `95 °C` avec TTL `30s`) et observer la disparition automatique de la ligne dans le tableau.

#### 4. Colonne droite (haut) — Graphique Séries Temporelles (`sensor_telemetry`)
- Courbe interactive **Chart.js** mise à jour toutes les 2 secondes pour le capteur sélectionné.
- Affiche la **température mesurée** en bleu cyan, ainsi que deux lignes pointillées représentant les **seuils Min (bleu)** et **Max (rouge)**.
- Lit uniquement les 35 derniers points de la partition du jour (`LIMIT 35`), déjà triés sur disque par `recorded_at DESC` (zéro tri en mémoire).

#### 5. Colonne droite (bas) — Inspecteur à 3 onglets
- **Onglet 1 — Lignes CQL & Décompte TTL Live** :
  - Affiche la requête CQL exacte exécutée et les 20 dernières mesures du capteur (horodatage, température, humidité, puissance, statut `NOMINAL` / `CRITICAL_HIGH` / `CRITICAL_LOW`).
  - La colonne **TTL Restant ScyllaDB (`Xs`)** décompte en direct chaque seconde jusqu'à l'expiration automatique de la donnée.
- **Onglet 2 — Flux d'Alertes (`sensor_alerts`)** :
  - Fil chronologique des anomalies critiques du jour (badge de sévérité `HIGH_TEMP` / `LOW_TEMP`, capteur concerné, valeur relevée vs seuil dépassé).
- **Onglet 3 — Architecture CQL (PoC)** :
  - Récapitulatif technique des schémas CQL (`sensor_telemetry` avec `TWCS`, `device_counters` et gestion du `TTL`).

---

### Page 2 — Tutoriel Interactif & Architecture (`/tuto`)

Conçue comme **support de présentation devant des étudiants**, cette page explique visuellement *pourquoi* ScyllaDB existe et fait construire *en direct* les données affichées sur le Dashboard :

#### 1. Barre de progression interactive (5 étapes)
- Permet de naviguer entre les sections et valide visuellement en vert chaque étape exécutée pendant la démonstration.

#### 2. Partie 1 — Pourquoi ScyllaDB ? (Approche graphique)
- **Comparaison en 3 piliers** : SQL classique (verrous & B-Tree) vs Apache Cassandra (pauses Garbage Collector JVM) vs **ScyllaDB (C++ / Seastar / Shard-per-Core)**.
- **Simulateur Graphique « Token-Aware & Shard-per-Core »** :
  - Saisissez un `device_id` et une date (`bucket_date`), la page calcule le hash de type `Murmur3`, affiche le **Token**, allume **le seul cœur CPU (Shard 0 à 3)** propriétaire de la partition et illustre l'empilement trié `recorded_at DESC` sur disque.
- **Graphique comparatif Chart.js (Latence P99)** :
  - Compare l'évolution de la latence P99 (ms) sous forte charge (`1k` à `100k ops/s`) entre SQL classique, Cassandra et ScyllaDB.

#### 3. Partie 2 — Tutoriel guidé en direct (étapes 2 à 5)
- **Étape 2 — Déclarer un capteur (`devices`)** : Prévisualisation CQL dynamique + bouton pour créer réellement un capteur de présentation (ex. `demo-amphi-01`).
- **Étape 3 — Écrire avec `USING TTL`, TWCS & Alerte** :
  - Schéma des fenêtres journalières **TWCS** (`Jour J-2 expiré → Drop O(1)`).
  - Boutons pour envoyer une mesure normale (`42.5 °C`) ou une alerte critique (`92.5 °C`) avec un TTL de `45s`.
  - **Moniteur Live du TTL** : barre de progression temps réel qui interroge l'API chaque seconde jusqu'à l'expiration automatique (`0s (Purgée)`).
- **Étape 4 — Ingestion haute fréquence & Compteurs (`device_counters`)** :
  - Explique pourquoi éviter `SELECT COUNT(*)` en NoSQL distribué et lance une vraie rafale de `500` ou `2 000` mesures sur le capteur du tutoriel avec mesure du débit (`ops/s`) et de la latence `P95`.
- **Étape 5 — Correspondance Architecture → Dashboard** :
  - 4 cartes reliant chaque table CQL (`devices`, `sensor_telemetry`, `device_counters`, `sensor_alerts`) à la zone exacte du Dashboard avec les compteurs en direct.
  - Bouton **« Ouvrir le Dashboard avec vos données »** qui redirige vers `/?device=demo-amphi-01` en sélectionnant automatiquement votre capteur de démo.

---

## Architecture Technique du Projet

```text
scylla/
├── run.sh                   # Script de lancement macOS / Linux (.venv + Uvicorn)
├── run.bat                  # Script de lancement Windows (.venv + Uvicorn)
├── requirements.txt         # Dépendances obligatoires (FastAPI, Uvicorn, Pydantic)
├── requirements-scylla.txt  # Dépendances optionnelles pour ScyllaDB Cloud / Cluster
├── document.pdf             # Cours concis et illustré sur ScyllaDB et l'application
├── README.md                # Prérequis obligatoires, guide des pages et architecture
├── data/                    # Base locale persistante (créée automatiquement au lancement)
└── app/
    ├── main.py              # Routes Web (/, /tuto) et API REST (/api/*)
    ├── database.py          # Moteur CQL local embarqué + support optionnel ScyllaDB Cloud
    ├── simulator.py         # Simulateur asynchrone de télémétrie IoT en arrière-plan
    ├── models.py            # Modèles de validation Pydantic
    └── static/
        ├── index.html       # Page 1 : Dashboard Live
        └── tutorial.html    # Page 2 : Tutoriel & Architecture ScyllaDB
```

---

## API REST disponible

| Méthode | Endpoint | Description |
|---|---|---|
| `GET` | `/api/cluster` | État du moteur, mode actif, totaux globaux et dernier benchmark |
| `GET` | `/api/devices` | Liste des capteurs avec leurs compteurs atomiques |
| `POST` | `/api/devices` | Enregistre un nouveau capteur dans `devices` |
| `GET` | `/api/telemetry/{device_id}` | Lit les `N` dernières mesures + `remaining_ttl` de la partition du jour |
| `POST` | `/api/telemetry` | Insère une mesure avec `ttl_seconds` et déclenche une alerte si hors seuils |
| `GET` | `/api/alerts` | Retourne les dernières alertes de la table `sensor_alerts` |
| `POST` | `/api/benchmark` | Exécute une rafale d'écritures concurrentes et mesure `ops/s` & `p95` |
| `POST` | `/api/simulator/toggle` | Met en pause ou reprend le simulateur temps réel |

---

## Connexion optionnelle à un vrai cluster ScyllaDB / ScyllaDB Cloud

Par défaut, l'application fonctionne sans Docker ni installation externe grâce au moteur embarqué (`data/scylla_local.db`). Pour la brancher sur un vrai cluster **ScyllaDB** ou **ScyllaDB Cloud**, installez simplement `scylla-driver` et passez `SCYLLA_HOSTS` :

```bash
.venv/bin/pip install -r requirements-scylla.txt
SCYLLA_HOSTS="node-0.aws.cloud.scylladb.com" \
SCYLLA_USERNAME="scylla" \
SCYLLA_PASSWORD="votre_password" \
.venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8000
```
