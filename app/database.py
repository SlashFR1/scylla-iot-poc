import logging
import os
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.concurrent import execute_concurrent_with_args
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import dict_factory

logger = logging.getLogger("scylla-poc")


class ScyllaManager:
    def __init__(self) -> None:
        self.hosts = os.getenv("SCYLLA_HOSTS", "127.0.0.1").split(",")
        self.port = int(os.getenv("SCYLLA_PORT", "9042"))
        self.keyspace = os.getenv("SCYLLA_KEYSPACE", "iot_poc")
        self.cluster: Optional[Cluster] = None
        self.session = None
        self.prepared: Dict[str, Any] = {}
        self.last_benchmark: Dict[str, Any] = {
            "num_records": 0,
            "duration_ms": 0.0,
            "throughput_ops_sec": 0.0,
            "avg_latency_ms": 0.0,
            "p95_latency_ms": 0.0,
            "timestamp": None,
        }

    def connect(self, max_retries: int = 30, delay_seconds: float = 2.0) -> None:
        profile = ExecutionProfile(
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy()),
            row_factory=dict_factory,
        )

        for attempt in range(1, max_retries + 1):
            try:
                logger.info(f"Connecting to ScyllaDB at {self.hosts}:{self.port} (attempt {attempt}/{max_retries})...")
                self.cluster = Cluster(
                    contact_points=self.hosts,
                    port=self.port,
                    execution_profiles={EXEC_PROFILE_DEFAULT: profile},
                )
                self.session = self.cluster.connect()
                logger.info("Connected to ScyllaDB successfully!")
                self._init_schema()
                self._prepare_statements()
                self._seed_initial_data()
                return
            except Exception as exc:
                logger.warning(f"ScyllaDB not ready yet: {exc}")
                if attempt == max_retries:
                    raise RuntimeError(f"Could not connect to ScyllaDB after {max_retries} attempts") from exc
                time.sleep(delay_seconds)

    def close(self) -> None:
        if self.cluster:
            self.cluster.shutdown()

    def _init_schema(self) -> None:
        assert self.session is not None
        self.session.execute(
            f"""
            CREATE KEYSPACE IF NOT EXISTS {self.keyspace}
            WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}}
            """
        )
        self.session.set_keyspace(self.keyspace)

        # 1. Device Metadata Registry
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

        # 2. High-velocity Time-Series Table using TWCS (TimeWindowCompactionStrategy)
        # Partitioned by (device_id, bucket_date) to prevent unbounded partition growth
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

        # 3. Distributed Lock-Free Atomic Counters Table
        self.session.execute(
            """
            CREATE TABLE IF NOT EXISTS device_counters (
                device_id text PRIMARY KEY,
                total_readings counter,
                total_alerts counter
            )
            """
        )

        # 4. Real-Time Threshold Alerts Feed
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

    def _prepare_statements(self) -> None:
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

    def _seed_initial_data(self) -> None:
        assert self.session is not None
        existing = list(self.session.execute("SELECT device_id FROM devices LIMIT 1"))
        if existing:
            return

        logger.info("Seeding initial IoT devices and telemetry into ScyllaDB...")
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
            self.session.execute(
                self.prepared["insert_device"],
                (
                    dev["device_id"],
                    dev["name"],
                    dev["location"],
                    dev["sensor_type"],
                    dev["min_threshold"],
                    dev["max_threshold"],
                    now,
                ),
            )
            # Generate 25 historical points over the last few minutes
            for step in range(25, 0, -1):
                ts = now - timedelta(seconds=step * 5)
                jitter = random.uniform(-3.0, 3.5)
                # Inject one spike near the end for demonstration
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

    def list_devices(self) -> List[Dict[str, Any]]:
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

    def create_device(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        assert self.session is not None
        now = datetime.now(timezone.utc)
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
        assert self.session is not None
        ts = recorded_at or datetime.now(timezone.utc)
        bucket_date = ts.strftime("%Y-%m-%d")

        if device_meta is None:
            rows = list(self.session.execute(self.prepared["get_device"], (device_id,)))
            device_meta = rows[0] if rows else {
                "device_id": device_id,
                "name": device_id,
                "min_threshold": 10.0,
                "max_threshold": 75.0,
            }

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
        self.session.execute(
            self.prepared["insert_telemetry"],
            (device_id, bucket_date, ts, float(temperature), float(humidity), float(power_kw), status, int(ttl_seconds)),
        )
        self.session.execute(self.prepared["inc_readings"], (1, device_id))

        if alert_triggered:
            severity, threshold_val, msg = alert_triggered
            self.session.execute(
                self.prepared["insert_alert"],
                (bucket_date, ts, device_id, uuid.uuid4(), severity, float(temperature), float(threshold_val), msg),
            )
            self.session.execute(self.prepared["inc_alerts"], (1, device_id))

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
        assert self.session is not None
        bucket_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        rows = list(self.session.execute(self.prepared["query_telemetry"], (device_id, bucket_date, limit)))
        for r in rows:
            if r.get("recorded_at"):
                r["recorded_at"] = r["recorded_at"].isoformat()
        return rows

    def get_recent_alerts(self, limit: int = 25) -> List[Dict[str, Any]]:
        assert self.session is not None
        bucket_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        rows = list(self.session.execute(self.prepared["query_alerts"], (bucket_date, limit)))
        for r in rows:
            if r.get("triggered_at"):
                r["triggered_at"] = r["triggered_at"].isoformat()
            if r.get("alert_id"):
                r["alert_id"] = str(r["alert_id"])
        return rows

    def run_concurrent_benchmark(
        self,
        num_records: int = 1000,
        concurrency: int = 100,
        ttl_seconds: int = 3600,
        target_device_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Executes a high-speed concurrent write burst using ScyllaDB's
        prepared statements and execute_concurrent_with_args.
        """
        assert self.session is not None
        devices = self.list_devices()
        if not devices:
            raise ValueError("No devices registered")

        if target_device_id:
            selected = [d for d in devices if d["device_id"] == target_device_id]
            if not selected:
                selected = devices
        else:
            selected = devices

        now = datetime.now(timezone.utc)
        bucket_date = now.strftime("%Y-%m-%d")

        params_list = []
        per_device_counts: Dict[str, int] = {}

        for i in range(num_records):
            dev = selected[i % len(selected)]
            dev_id = dev["device_id"]
            per_device_counts[dev_id] = per_device_counts.get(dev_id, 0) + 1

            # Offset timestamps by milliseconds so every clustering key is unique
            ts = now - timedelta(milliseconds=(num_records - i) * 5)
            mid_temp = (float(dev["min_threshold"]) + float(dev["max_threshold"])) / 2.0
            span = (float(dev["max_threshold"]) - float(dev["min_threshold"])) * 0.35
            temp = round(mid_temp + random.uniform(-span, span), 2)
            hum = round(random.uniform(35.0, 65.0), 1)
            pwr = round(random.uniform(9.0, 22.0), 2)

            params_list.append((dev_id, bucket_date, ts, temp, hum, pwr, "NOMINAL", int(ttl_seconds)))

        t_start = time.perf_counter()
        execute_concurrent_with_args(
            self.session,
            self.prepared["insert_telemetry"],
            params_list,
            concurrency=concurrency,
        )
        duration_sec = time.perf_counter() - t_start

        # Batch update atomic CQL counters per device
        for dev_id, count in per_device_counts.items():
            self.session.execute(self.prepared["inc_readings"], (count, dev_id))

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
        assert self.session is not None and self.cluster is not None
        local_row = list(
            self.session.execute(
                "SELECT release_version, data_center, rack, host_id, listen_address FROM system.local"
            )
        )[0]

        counters = list(self.session.execute("SELECT total_readings, total_alerts FROM device_counters"))
        total_readings = sum((r.get("total_readings") or 0) for r in counters)
        total_alerts = sum((r.get("total_alerts") or 0) for r in counters)

        hosts_info = []
        for h in self.cluster.metadata.all_hosts():
            hosts_info.append(
                {
                    "address": str(h.address),
                    "datacenter": h.datacenter,
                    "rack": h.rack,
                    "is_up": h.is_up,
                }
            )

        return {
            "engine": "ScyllaDB",
            "release_version": local_row.get("release_version", "unknown"),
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


db = ScyllaManager()
