import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.database import db
from app.models import BenchmarkRequest, DeviceCreate, TelemetryIngest
from app.simulator import simulator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)

STATIC_DIR = Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(app: FastAPI):
    await asyncio.to_thread(db.connect)
    simulator.start()
    yield
    simulator.stop()
    await asyncio.to_thread(db.close)


app = FastAPI(
    title="ScyllaDB IoT Telemetry & Real-Time Alerting PoC",
    description="High-throughput time-series ingestion, CQL atomic counters, TWCS & TTL expiration on ScyllaDB.",
    version="1.0.0",
    lifespan=lifespan,
)

app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")


@app.get("/", include_in_schema=False)
async def root():
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/tuto", include_in_schema=False)
@app.get("/tutorial", include_in_schema=False)
async def tutorial():
    return FileResponse(STATIC_DIR / "tutorial.html")


@app.get("/api/cluster")
async def get_cluster_status():
    data = await asyncio.to_thread(db.get_cluster_overview)
    data["simulator_running"] = simulator.running
    return data


@app.get("/api/devices")
async def get_devices():
    return await asyncio.to_thread(db.list_devices)


@app.post("/api/devices")
async def create_device(payload: DeviceCreate):
    if payload.min_threshold >= payload.max_threshold:
        raise HTTPException(
            status_code=400,
            detail="min_threshold doit être strictement inférieur à max_threshold",
        )
    return await asyncio.to_thread(db.create_device, payload.model_dump())


@app.get("/api/telemetry/{device_id}")
async def get_device_telemetry(device_id: str, limit: int = Query(default=40, ge=5, le=200)):
    return await asyncio.to_thread(db.get_telemetry, device_id, limit)


@app.post("/api/telemetry")
async def ingest_telemetry(payload: TelemetryIngest):
    return await asyncio.to_thread(
        db.ingest_reading,
        payload.device_id,
        payload.temperature,
        payload.humidity,
        payload.power_kw,
        payload.ttl_seconds,
    )


@app.get("/api/alerts")
async def get_alerts(limit: int = Query(default=25, ge=5, le=100)):
    return await asyncio.to_thread(db.get_recent_alerts, limit)


@app.post("/api/benchmark")
async def run_benchmark(payload: BenchmarkRequest):
    return await asyncio.to_thread(
        db.run_concurrent_benchmark,
        payload.num_records,
        payload.concurrency,
        payload.ttl_seconds,
        payload.device_id,
    )


@app.post("/api/simulator/toggle")
async def toggle_simulator():
    if simulator.running:
        simulator.stop()
    else:
        simulator.start()
    return {"simulator_running": simulator.running}
