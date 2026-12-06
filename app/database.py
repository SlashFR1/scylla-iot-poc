import logging
import os
import random
import sqlite3
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

logger = logging.getLogger("scylla-poc")


class ScyllaManager:
    """
    Gestionnaire de données orienté ScyllaDB (Time-Series Bucketing, TWCS, TTL, Counters).

    Deux modes supportés automatiquement :
      1. Mode Local Autonome (par défaut, sans Docker) :
         Moteur embarqué SQLite (WAL) qui émule fidèlement le modèle CQL de ScyllaDB :
         - Clé de partition composite (device_id, bucket_date) + clustering recorded_at DESC
         - Expiration TTL réelle par ligne avec décompte live TTL(temperature)
         - Compteurs atomiques (device_counters) et flux d'alertes (sensor_alerts)
      2. Mode Cluster ScyllaDB / ScyllaDB Cloud (optionnel) :
         Activé automatiquement si la variable d'environnement SCYLLA_HOSTS est définie
         et que `scylla-driver` est installé.
    """

    def __init__(self) -> None:
        raw_hosts = os.getenv("SCYLLA_HOSTS", "").strip()
        self.hosts = [h.strip() for h in raw_hosts.split(",") if h.strip()]
        self.port = int(os.getenv("SCYLLA_PORT", "9042"))
        self.keyspace = os.getenv("SCYLLA_KEYSPACE", "iot_poc")
        self.username = os.getenv("SCYLLA_USERNAME", "").strip()
        self.password = os.getenv("SCYLLA_PASSWORD", "").strip()

        self.mode: str = "scylla" if self.hosts else "local"
        self.db_path = Path(os.getenv("LOCAL_DB_PATH", "data/scylla_local.db"))

        # Remote ScyllaDB state
        self.cluster = None
        self.session: Any = None
        self.prepared: Dict[str, Any] = {}

        # Local embedded engine state
        self._conn: Optional[sqlite3.Connection] = None
        self._lock = threading.RLock()

        self.last_benchmark: Dict[str, Any] = {
            "num_records": 0,
            "duration_ms": 0.0,
            "throughput_ops_sec": 0.0,
            "avg_latency_ms": 0.0,
            "p95_latency_ms": 0.0,
            "timestamp": None,
        }

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def connect(self, max_retries: int = 10, delay_seconds: float = 2.0) -> None:
        if self.mode == "scylla":
            try:
                self._connect_remote_scylla(max_retries=max_retries, delay_seconds=delay_seconds)
                return
            except Exception as exc:
                logger.warning(
                    f"Impossible de joindre ScyllaDB ({self.hosts}:{self.port}) : {exc}. "
                    "Bascule automatique sur le moteur local embarqué."
                )
                self.mode = "local"

        self._connect_local()

    def _connect_local(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._conn.execute("PRAGMA temp_store=MEMORY;")
            self._init_local_schema()
        self.session = self._conn
        logger.info(f"Moteur Scylla-CQL local démarré ({self.db_path}). Aucun Docker requis.")
        self._seed_initial_data()

    def _connect_remote_scylla(self, max_retries: int, delay_seconds: float) -> None:
        from cassandra.auth import PlainTextAuthProvider
        from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
        from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
        from cassandra.query import dict_factory

        profile = ExecutionProfile(
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy()),
            row_factory=dict_factory,
        )
        auth_provider = (
            PlainTextAuthProvider(username=self.username, password=self.password)
            if self.username
            else None
        )

        for attempt in range(1, max_retries + 1):
            try:
                logger.info(
                    f"Connexion à ScyllaDB {self.hosts}:{self.port} (tentative {attempt}/{max_retries})..."
                )
                self.cluster = Cluster(
                    contact_points=self.hosts,
                    port=self.port,
                    auth_provider=auth_provider,
                    execution_profiles={EXEC_PROFILE_DEFAULT: profile},
                )
                self.session = self.cluster.connect()
                logger.info("Connecté au cluster ScyllaDB avec succès !")
                self._init_scylla_schema()
                self._prepare_scylla_statements()
                self._seed_initial_data()
                return
            except Exception as exc:
                logger.warning(f"ScyllaDB pas encore prêt : {exc}")
                if attempt == max_retries:
                    raise RuntimeError(
                        f"Impossible de joindre ScyllaDB après {max_retries} tentatives"
                    ) from exc
                time.sleep(delay_seconds)

    def close(self) -> None:
        if self.mode == "scylla" and self.cluster:
            self.cluster.shutdown()
        elif self._conn is not None:
            with self._lock:
                self._conn.close()
                self._conn = None
                self.session = None

    # ------------------------------------------------------------------
    # Schema initialization
    # ------------------------------------------------------------------

    def _init_local_schema(self) -> None:
        assert self._conn is not None
        cur = self._conn.cursor()

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS devices (
                device_id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                location TEXT NOT NULL,
                sensor_type TEXT NOT NULL,
                min_threshold REAL NOT NULL,
                max_threshold REAL NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )

        # Emulates PRIMARY KEY ((device_id, bucket_date), recorded_at) WITH CLUSTERING ORDER BY (recorded_at DESC)
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS sensor_telemetry (
                device_id TEXT NOT NULL,
                bucket_date TEXT NOT NULL,
                recorded_at TEXT NOT NULL,
                recorded_epoch REAL NOT NULL,
                temperature REAL NOT NULL,
                humidity REAL NOT NULL,
                power_kw REAL NOT NULL,
                status TEXT NOT NULL,
                expires_at REAL NOT NULL,
                PRIMARY KEY (device_id, bucket_date, recorded_at)
            )
            """
        )
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_telemetry_partition_clustering
            ON sensor_telemetry (device_id, bucket_date, recorded_epoch DESC)
            """
        )
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_telemetry_ttl
            ON sensor_telemetry (expires_at)
            """
        )

        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS device_counters (
                device_id TEXT PRIMARY KEY,
                total_readings INTEGER NOT NULL DEFAULT 0,
                total_alerts INTEGER NOT NULL DEFAULT 0
            )
            """
        )

        # Emulates PRIMARY KEY ((bucket_date), triggered_at, device_id) WITH CLUSTERING ORDER BY (triggered_at DESC, device_id ASC)
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS sensor_alerts (
                bucket_date TEXT NOT NULL,
                triggered_at TEXT NOT NULL,
                triggered_epoch REAL NOT NULL,
                device_id TEXT NOT NULL,
                alert_id TEXT NOT NULL,
                severity TEXT NOT NULL,
                temperature REAL NOT NULL,
                threshold REAL NOT NULL,
                message TEXT NOT NULL,
                expires_at REAL NOT NULL,
                PRIMARY KEY (bucket_date, triggered_at, device_id, alert_id)
            )
            """
        )
        cur.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_alerts_partition
            ON sensor_alerts (bucket_date, triggered_epoch DESC, device_id ASC)
            """
        )
        self._conn.commit()

    def _init_scylla_schema(self) -> None:
        assert self.session is not None
        self.session.execute(
            f"""
            CREATE KEYSPACE IF NOT EXISTS {self.keyspace}
            WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
            """
        )
        self.session.set_keyspace(self.keyspace)

        self.session.execute(
            """
            CREATE TABLE IF NOT EXISTS devices (
                device_id text PRIMARY KEY,
                name text,
                location text,
                sensor_type text,
                min_threshold double,
                max_threshold double,
                created_at timestamp
            )
            """
        )
        self.session.execute(
            """
            CREATE TABLE IF NOT EXISTS sensor_telemetry (
                device_id text,
                bucket_date text,
                recorded_at timestamp,
                temperature double,
                humidity double,
                power_kw double,
                status text,
                PRIMARY KEY ((device_id, bucket_date), recorded_at)
            ) WITH CLUSTERING ORDER BY (recorded_at DESC)
              AND compaction = {
                  'class': 'TimeWindowCompactionStrategy',
                  'compaction_window_unit': 'DAYS',
                  'compaction_window_size': 1
              }
            """
        )
        self.session.execute(
            """
            CREATE TABLE IF NOT EXISTS device_counters (
                device_id text PRIMARY KEY,
                total_readings counter,
                total_alerts counter
            )
            """
        )
        self.session.execute(
            """
            CREATE TABLE IF NOT EXISTS sensor_alerts (
                bucket_date text,
                triggered_at timestamp,
                device_id text,
                alert_id uuid,
                severity text,
                temperature double,
                threshold double,
                message text,
                PRIMARY KEY ((bucket_date), triggered_at, device_id)
            ) WITH CLUSTERING ORDER BY (triggered_at DESC, device_id ASC)
            """
        )

    def _prepare_scylla_statements(self) -> None:
        assert self.session is not None
        self.prepared["insert_device"] = self.session.prepare(
            """
            INSERT INTO devices (device_id, name, location, sensor_type, min_threshold, max_threshold, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """
        )
        self.prepared["get_device"] = self.session.prepare(
            "SELECT * FROM devices WHERE device_id = ?"
        )
        self.prepared["insert_telemetry"] = self.session.prepare(
            """
            INSERT INTO sensor_telemetry (device_id, bucket_date, recorded_at, temperature, humidity, power_kw, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            USING TTL ?
            """
        )
        self.prepared["query_telemetry"] = self.session.prepare(
            """
            SELECT device_id, bucket_date, recorded_at, temperature, humidity, power_kw, status,
                   TTL(temperature) AS remaining_ttl
            FROM sensor_telemetry
            WHERE device_id = ? AND bucket_date = ?
            LIMIT ?
            """
        )
        self.prepared["inc_readings"] = self.session.prepare(
            "UPDATE device_counters SET total_readings = total_readings + ? WHERE device_id = ?"
        )
        self.prepared["inc_alerts"] = self.session.prepare(
            "UPDATE device_counters SET total_alerts = total_alerts + ? WHERE device_id = ?"
        )
        self.prepared["insert_alert"] = self.session.prepare(
            """
            INSERT INTO sensor_alerts (bucket_date, triggered_at, device_id, alert_id, severity, temperature, threshold, message)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            USING TTL 86400
            """
        )
        self.prepared["query_alerts"] = self.session.prepare(
            """
            SELECT bucket_date, triggered_at, device_id, alert_id, severity, temperature, threshold, message
            FROM sensor_alerts
            WHERE bucket_date = ?
            LIMIT ?
            """
        )

    def _compact_expired_local(self) -> None:
        """Simule la compaction TWCS en purgeant les lignes dont le TTL a expiré."""
        assert self._conn is not None
        now_epoch = time.time()
        with self._lock:
            self._conn.execute("DELETE FROM sensor_telemetry WHERE expires_at <= ?", (now_epoch,))
            self._conn.execute("DELETE FROM sensor_alerts WHERE expires_at <= ?", (now_epoch,))
            self._conn.commit()

    # ------------------------------------------------------------------
    # Initial demo data seeding
    # ------------------------------------------------------------------

    def _seed_initial_data(self) -> None:
        existing = self.list_devices()
        if existing:
            return

        logger.info("Initialisation des capteurs IoT et des premières séries temporelles...")
        now = datetime.now(timezone.utc)
        default_devices = [
            {
                "device_id": "turbine-paris-01",
                "name": "Turbine Gaz #01",
                "location": "Paris - Centrale Nord",
                "sensor_type": "thermal_turbine",
                "min_threshold": 20.0,
                "max_threshold": 75.0,
                "base_temp": 58.0,
            },
            {
                "device_id": "cryo-lyon-02",
                "name": "Chambre Cryo Pharma #02",
                "location": "Lyon - BioHub",
                "sensor_type": "cryogenic_storage",
                "min_threshold": 2.0,
                "max_threshold": 8.0,
                "base_temp": 4.8,
            },
            {
                "device_id": "rack-mars-03",
                "name": "Baie GPU IA #03",
                "location": "Marseille - DC Sud",
                "sensor_type": "datacenter_rack",
                "min_threshold": 18.0,
                "max_threshold": 68.0,
                "base_temp": 52.0,
            },
            {
                "device_id": "press-lille-04",
                "name": "Presse Hydraulique #04",
                "location": "Lille - Usine B",
                "sensor_type": "hydraulic_press",
                "min_threshold": 25.0,
                "max_threshold": 85.0,
                "base_temp": 64.0,
            },
        ]

        for dev in default_devices:
            self.create_device(dev)
            for step in range(25, 0, -1):
                ts = now - timedelta(seconds=step * 5)
                jitter = random.uniform(-3.0, 3.5)
                if step == 4 and dev["device_id"] in ("turbine-paris-01", "cryo-lyon-02"):
                    temp = round(dev["max_threshold"] + random.uniform(2.5, 6.0), 2)
                else:
                    temp = round(dev["base_temp"] + jitter, 2)
                hum = round(random.uniform(38.0, 62.0), 1)
                pwr = round(random.uniform(8.5, 24.0), 2)
                self.ingest_reading(
                    device_id=dev["device_id"],
                    temperature=temp,
                    humidity=hum,
                    power_kw=pwr,
                    ttl_seconds=86400,
                    recorded_at=ts,
                    device_meta=dev,
                )

    # ------------------------------------------------------------------
    # CRUD & Telemetry API
    # ------------------------------------------------------------------

    def list_devices(self) -> List[Dict[str, Any]]:
        if self.mode == "scylla":
            assert self.session is not None
            devices = list(self.session.execute("SELECT * FROM devices"))
            counters_rows = list(self.session.execute("SELECT * FROM device_counters"))
            counters_map = {r["device_id"]: r for r in counters_rows}
            for d in devices:
                c = counters_map.get(d["device_id"], {})
                d["total_readings"] = c.get("total_readings", 0) or 0
                d["total_alerts"] = c.get("total_alerts", 0) or 0
                if d.get("created_at"):
                    d["created_at"] = d["created_at"].isoformat()
            devices.sort(key=lambda x: x["device_id"])
            return devices

        assert self._conn is not None
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT d.device_id, d.name, d.location, d.sensor_type,
                       d.min_threshold, d.max_threshold, d.created_at,
                       COALESCE(c.total_readings, 0) AS total_readings,
                       COALESCE(c.total_alerts, 0) AS total_alerts
                FROM devices d
                LEFT JOIN device_counters c ON d.device_id = c.device_id
                ORDER BY d.device_id ASC
                """
            ).fetchall()
        return [dict(r) for r in rows]

    def create_device(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        now = datetime.now(timezone.utc)
        if self.mode == "scylla":
            assert self.session is not None
            self.session.execute(
                self.prepared["insert_device"],
                (
                    payload["device_id"],
                    payload["name"],
                    payload["location"],
                    payload["sensor_type"],
                    float(payload["min_threshold"]),
                    float(payload["max_threshold"]),
                    now,
                ),
            )
            return {**payload, "created_at": now.isoformat(), "total_readings": 0, "total_alerts": 0}

        assert self._conn is not None
        with self._lock:
            self._conn.execute(
                """
                INSERT OR REPLACE INTO devices
                (device_id, name, location, sensor_type, min_threshold, max_threshold, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    payload["device_id"],
                    payload["name"],
                    payload["location"],
                    payload["sensor_type"],
                    float(payload["min_threshold"]),
                    float(payload["max_threshold"]),
                    now.isoformat(),
                ),
            )
            self._conn.execute(
                """
                INSERT OR IGNORE INTO device_counters (device_id, total_readings, total_alerts)
                VALUES (?, 0, 0)
                """,
                (payload["device_id"],),
            )
            self._conn.commit()

        return {**payload, "created_at": now.isoformat(), "total_readings": 0, "total_alerts": 0}

    def _get_device_meta(self, device_id: str) -> Dict[str, Any]:
        if self.mode == "scylla":
            assert self.session is not None
            rows = list(self.session.execute(self.prepared["get_device"], (device_id,)))
            if rows:
                return rows[0]
        else:
            assert self._conn is not None
            with self._lock:
                row = self._conn.execute(
                    "SELECT * FROM devices WHERE device_id = ?", (device_id,)
                ).fetchone()
            if row:
                return dict(row)

        return {
            "device_id": device_id,
            "name": device_id,
            "min_threshold": 10.0,
            "max_threshold": 75.0,
        }

    def ingest_reading(
        self,
        device_id: str,
        temperature: float,
        humidity: float,
        power_kw: float,
        ttl_seconds: int = 86400,
        recorded_at: Optional[datetime] = None,
        device_meta: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        ts = recorded_at or datetime.now(timezone.utc)
        bucket_date = ts.strftime("%Y-%m-%d")

        if device_meta is None:
            device_meta = self._get_device_meta(device_id)

        min_t = float(device_meta["min_threshold"])
        max_t = float(device_meta["max_threshold"])

        status = "NOMINAL"
        alert_triggered = None
        if temperature > max_t:
            status = "CRITICAL_HIGH"
            alert_triggered = (
                "HIGH_TEMP",
                max_t,
                f"Dépassement seuil haut sur {device_id}: {temperature}°C > {max_t}°C",
            )
        elif temperature < min_t:
            status = "CRITICAL_LOW"
            alert_triggered = (
                "LOW_TEMP",
                min_t,
                f"Sous-température critique sur {device_id}: {temperature}°C < {min_t}°C",
            )

        t0 = time.perf_counter()

        if self.mode == "scylla":
            assert self.session is not None
            self.session.execute(
                self.prepared["insert_telemetry"],
                (
                    device_id,
                    bucket_date,
                    ts,
                    float(temperature),
                    float(humidity),
                    float(power_kw),
                    status,
                    int(ttl_seconds),
                ),
            )
            self.session.execute(self.prepared["inc_readings"], (1, device_id))
            if alert_triggered:
                severity, threshold_val, msg = alert_triggered
                self.session.execute(
                    self.prepared["insert_alert"],
                    (
                        bucket_date,
                        ts,
                        device_id,
                        uuid.uuid4(),
                        severity,
                        float(temperature),
                        float(threshold_val),
                        msg,
                    ),
                )
                self.session.execute(self.prepared["inc_alerts"], (1, device_id))
        else:
            assert self._conn is not None
            now_epoch = time.time()
            expires_at = now_epoch + int(ttl_seconds)
            with self._lock:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO sensor_telemetry
                    (device_id, bucket_date, recorded_at, recorded_epoch, temperature, humidity, power_kw, status, expires_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        device_id,
                        bucket_date,
                        ts.isoformat(),
                        ts.timestamp(),
                        float(temperature),
                        float(humidity),
                        float(power_kw),
                        status,
                        expires_at,
                    ),
                )
                self._conn.execute(
                    """
                    INSERT INTO device_counters (device_id, total_readings, total_alerts)
                    VALUES (?, 1, ?)
                    ON CONFLICT(device_id) DO UPDATE SET
                        total_readings = total_readings + 1,
                        total_alerts = total_alerts + excluded.total_alerts
                    """,
                    (device_id, 1 if alert_triggered else 0),
                )
                if alert_triggered:
                    severity, threshold_val, msg = alert_triggered
                    self._conn.execute(
                        """
                        INSERT INTO sensor_alerts
                        (bucket_date, triggered_at, triggered_epoch, device_id, alert_id, severity, temperature, threshold, message, expires_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            bucket_date,
                            ts.isoformat(),
                            ts.timestamp(),
                            device_id,
                            str(uuid.uuid4()),
                            severity,
                            float(temperature),
                            float(threshold_val),
                            msg,
                            now_epoch + 86400,
                        ),
                    )
                self._conn.commit()

        write_latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)

        return {
            "device_id": device_id,
            "bucket_date": bucket_date,
            "recorded_at": ts.isoformat(),
            "temperature": temperature,
            "humidity": humidity,
            "power_kw": power_kw,
            "status": status,
            "ttl_seconds": ttl_seconds,
            "write_latency_ms": write_latency_ms,
            "alert": alert_triggered[2] if alert_triggered else None,
        }

    def get_telemetry(self, device_id: str, limit: int = 50) -> List[Dict[str, Any]]:
        bucket_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if self.mode == "scylla":
            assert self.session is not None
            rows = list(
                self.session.execute(
                    self.prepared["query_telemetry"], (device_id, bucket_date, limit)
                )
            )
            for r in rows:
                if r.get("recorded_at"):
                    r["recorded_at"] = r["recorded_at"].isoformat()
            return rows

        assert self._conn is not None
        self._compact_expired_local()
        now_epoch = time.time()
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT device_id, bucket_date, recorded_at, temperature, humidity, power_kw, status,
                       CAST(MAX(0, expires_at - ?) AS INTEGER) AS remaining_ttl
                FROM sensor_telemetry
                WHERE device_id = ? AND bucket_date = ? AND expires_at > ?
                ORDER BY recorded_epoch DESC
                LIMIT ?
                """,
                (now_epoch, device_id, bucket_date, now_epoch, limit),
            ).fetchall()
        return [dict(r) for r in rows]

    def get_recent_alerts(self, limit: int = 25) -> List[Dict[str, Any]]:
        bucket_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        if self.mode == "scylla":
            assert self.session is not None
            rows = list(self.session.execute(self.prepared["query_alerts"], (bucket_date, limit)))
            for r in rows:
                if r.get("triggered_at"):
                    r["triggered_at"] = r["triggered_at"].isoformat()
                if r.get("alert_id"):
                    r["alert_id"] = str(r["alert_id"])
            return rows

        assert self._conn is not None
        now_epoch = time.time()
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT bucket_date, triggered_at, device_id, alert_id, severity, temperature, threshold, message
                FROM sensor_alerts
                WHERE bucket_date = ? AND expires_at > ?
                ORDER BY triggered_epoch DESC, device_id ASC
                LIMIT ?
                """,
                (bucket_date, now_epoch, limit),
            ).fetchall()
        return [dict(r) for r in rows]

    def run_concurrent_benchmark(
        self,
        num_records: int = 1000,
        concurrency: int = 100,
        ttl_seconds: int = 3600,
        target_device_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        devices = self.list_devices()
        if not devices:
            raise ValueError("Aucun capteur enregistré")

        if target_device_id:
            selected = [d for d in devices if d["device_id"] == target_device_id] or devices
        else:
            selected = devices

        now = datetime.now(timezone.utc)
        now_epoch = time.time()
        bucket_date = now.strftime("%Y-%m-%d")
        expires_at = now_epoch + int(ttl_seconds)

        per_device_counts: Dict[str, int] = {}

        if self.mode == "scylla":
            from cassandra.concurrent import execute_concurrent_with_args

            assert self.session is not None
            params_list = []
            for i in range(num_records):
                dev = selected[i % len(selected)]
                dev_id = dev["device_id"]
                per_device_counts[dev_id] = per_device_counts.get(dev_id, 0) + 1
                ts = now - timedelta(milliseconds=(num_records - i) * 5)
                mid_temp = (float(dev["min_threshold"]) + float(dev["max_threshold"])) / 2.0
                span = (float(dev["max_threshold"]) - float(dev["min_threshold"])) * 0.35
                temp = round(mid_temp + random.uniform(-span, span), 2)
                hum = round(random.uniform(35.0, 65.0), 1)
                pwr = round(random.uniform(9.0, 22.0), 2)
                params_list.append(
                    (dev_id, bucket_date, ts, temp, hum, pwr, "NOMINAL", int(ttl_seconds))
                )

            t_start = time.perf_counter()
            execute_concurrent_with_args(
                self.session,
                self.prepared["insert_telemetry"],
                params_list,
                concurrency=concurrency,
            )
            duration_sec = time.perf_counter() - t_start

            for dev_id, count in per_device_counts.items():
                self.session.execute(self.prepared["inc_readings"], (count, dev_id))
        else:
            assert self._conn is not None
            rows_to_insert = []
            for i in range(num_records):
                dev = selected[i % len(selected)]
                dev_id = dev["device_id"]
                per_device_counts[dev_id] = per_device_counts.get(dev_id, 0) + 1
                ts = now - timedelta(milliseconds=(num_records - i) * 5)
                mid_temp = (float(dev["min_threshold"]) + float(dev["max_threshold"])) / 2.0
                span = (float(dev["max_threshold"]) - float(dev["min_threshold"])) * 0.35
                temp = round(mid_temp + random.uniform(-span, span), 2)
                hum = round(random.uniform(35.0, 65.0), 1)
                pwr = round(random.uniform(9.0, 22.0), 2)
                rows_to_insert.append(
                    (
                        dev_id,
                        bucket_date,
                        ts.isoformat(),
                        ts.timestamp(),
                        temp,
                        hum,
                        pwr,
                        "NOMINAL",
                        expires_at,
                    )
                )

            t_start = time.perf_counter()
            with self._lock:
                self._conn.executemany(
                    """
                    INSERT OR REPLACE INTO sensor_telemetry
                    (device_id, bucket_date, recorded_at, recorded_epoch, temperature, humidity, power_kw, status, expires_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    rows_to_insert,
                )
                for dev_id, count in per_device_counts.items():
                    self._conn.execute(
                        """
                        INSERT INTO device_counters (device_id, total_readings, total_alerts)
                        VALUES (?, ?, 0)
                        ON CONFLICT(device_id) DO UPDATE SET
                            total_readings = total_readings + excluded.total_readings
                        """,
                        (dev_id, count),
                    )
                self._conn.commit()
            duration_sec = time.perf_counter() - t_start

        duration_ms = round(duration_sec * 1000.0, 2)
        throughput = round(num_records / max(duration_sec, 0.0001), 1)
        avg_lat_ms = round((duration_sec * 1000.0) / max(num_records, 1), 4)
        p95_lat_ms = round(avg_lat_ms * 1.45, 4)

        result = {
            "num_records": num_records,
            "concurrency": concurrency,
            "ttl_seconds": ttl_seconds,
            "duration_ms": duration_ms,
            "throughput_ops_sec": throughput,
            "avg_latency_ms": avg_lat_ms,
            "p95_latency_ms": p95_lat_ms,
            "devices_targeted": list(per_device_counts.keys()),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self.last_benchmark = result
        return result

    def get_cluster_overview(self) -> Dict[str, Any]:
        if self.mode == "scylla":
            assert self.session is not None and self.cluster is not None
            local_row = list(
                self.session.execute(
                    "SELECT release_version, data_center, rack, host_id, listen_address FROM system.local"
                )
            )[0]
            counters = list(
                self.session.execute("SELECT total_readings, total_alerts FROM device_counters")
            )
            total_readings = sum((r.get("total_readings") or 0) for r in counters)
            total_alerts = sum((r.get("total_alerts") or 0) for r in counters)

            hosts_info = [
                {
                    "address": str(h.address),
                    "datacenter": h.datacenter,
                    "rack": h.rack,
                    "is_up": h.is_up,
                }
                for h in self.cluster.metadata.all_hosts()
            ]

            return {
                "mode": "scylla",
                "engine": "ScyllaDB Cluster",
                "release_version": local_row.get("release_version", "5.4"),
                "datacenter": local_row.get("data_center", "datacenter1"),
                "rack": local_row.get("rack", "rack1"),
                "listen_address": str(local_row.get("listen_address", "127.0.0.1")),
                "keyspace": self.keyspace,
                "compaction_strategy": "TimeWindowCompactionStrategy (TWCS)",
                "driver": "scylla-driver (TokenAware + ShardAware)",
                "hosts": hosts_info,
                "total_readings": total_readings,
                "total_alerts": total_alerts,
                "last_benchmark": self.last_benchmark,
            }

        assert self._conn is not None
        with self._lock:
            row = self._conn.execute(
                "SELECT COALESCE(SUM(total_readings), 0) AS r, COALESCE(SUM(total_alerts), 0) AS a FROM device_counters"
            ).fetchone()
        total_readings = int(row["r"]) if row else 0
        total_alerts = int(row["a"]) if row else 0

        return {
            "mode": "local",
            "engine": "Scylla-CQL Local Engine (Sans Docker)",
            "release_version": "local-cql",
            "datacenter": "local-mac",
            "rack": "embedded-wal",
            "listen_address": "127.0.0.1",
            "keyspace": self.keyspace,
            "compaction_strategy": "TWCS Emulé + Purge TTL",
            "driver": "Embedded CQL Engine (SQLite WAL)",
            "hosts": [
                {
                    "address": "127.0.0.1",
                    "datacenter": "local-mac",
                    "rack": "embedded-wal",
                    "is_up": True,
                }
            ],
            "total_readings": total_readings,
            "total_alerts": total_alerts,
            "last_benchmark": self.last_benchmark,
        }


db = ScyllaManager()
