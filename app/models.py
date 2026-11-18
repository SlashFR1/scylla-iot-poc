from typing import Optional
from pydantic import BaseModel, Field


class DeviceCreate(BaseModel):
    device_id: str = Field(..., min_length=2, max_length=50, examples=["sensor-paris-01"])
    name: str = Field(..., min_length=2, max_length=80, examples=["Turbine Cryo #1"])
    location: str = Field(..., min_length=2, max_length=80, examples=["Paris - Zone Nord"])
    sensor_type: str = Field(default="industrial_thermal", examples=["industrial_thermal"])
    min_threshold: float = Field(default=15.0)
    max_threshold: float = Field(default=75.0)


class TelemetryIngest(BaseModel):
    device_id: str = Field(..., examples=["sensor-paris-01"])
    temperature: float = Field(..., examples=[42.5])
    humidity: float = Field(default=48.0, ge=0.0, le=100.0)
    power_kw: float = Field(default=12.4, ge=0.0)
    ttl_seconds: int = Field(default=86400, ge=10, le=2592000, description="ScyllaDB row TTL in seconds")


class BenchmarkRequest(BaseModel):
    num_records: int = Field(default=1000, ge=50, le=10000)
    concurrency: int = Field(default=100, ge=10, le=500)
    ttl_seconds: int = Field(default=3600, ge=30, le=86400)
    device_id: Optional[str] = None
