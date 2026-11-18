import asyncio
import logging
import random
from typing import Optional

from app.database import db

logger = logging.getLogger("scylla-poc.simulator")


class TelemetrySimulator:
    def __init__(self) -> None:
        self.running: bool = True
        self.interval_seconds: float = 2.0
        self.anomaly_probability: float = 0.14
        self._task: Optional[asyncio.Task] = None

    def start(self) -> None:
        if self._task is None or self._task.done():
            self.running = True
            self._task = asyncio.create_task(self._loop())
            logger.info("Background IoT telemetry simulator started.")

    def stop(self) -> None:
        self.running = False
        logger.info("Background IoT telemetry simulator paused.")

    async def _loop(self) -> None:
        while True:
            try:
                if self.running and db.session is not None:
                    devices = await asyncio.to_thread(db.list_devices)
                    for dev in devices:
                        min_t = float(dev["min_threshold"])
                        max_t = float(dev["max_threshold"])
                        mid_t = (min_t + max_t) / 2.0
                        half_range = (max_t - min_t) / 2.0

                        # Decide whether to generate a normal reading or an anomaly spike
                        if random.random() < self.anomaly_probability:
                            if random.random() < 0.75:
                                temp = round(max_t + random.uniform(1.2, max(3.5, half_range * 0.25)), 2)
                            else:
                                temp = round(min_t - random.uniform(1.2, max(2.5, half_range * 0.2)), 2)
                        else:
                            temp = round(mid_t + random.uniform(-half_range * 0.65, half_range * 0.65), 2)

                        hum = round(random.uniform(35.0, 68.0), 1)
                        pwr = round(random.uniform(8.0, 26.0), 2)

                        await asyncio.to_thread(
                            db.ingest_reading,
                            dev["device_id"],
                            temp,
                            hum,
                            pwr,
                            3600,
                            None,
                            dev,
                        )
            except Exception as exc:
                logger.warning(f"Simulator tick error: {exc}")

            await asyncio.sleep(self.interval_seconds)


simulator = TelemetrySimulator()
