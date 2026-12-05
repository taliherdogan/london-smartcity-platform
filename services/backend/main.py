"""Greater London Smart City — Resilient FastAPI Real-Time WebSocket & Control Backend.

Infrastructure Hardening:
- Pooled async Redis client with timeouts, retries, and graceful 503 degradation.
- Non-blocking concurrent WebSocket fan-out (asyncio.gather + per-client send timeout)
  so slow/stalled browsers are evicted immediately and never block Redis Pub/Sub.
- Latest-frame coalescing buffer so burst traffic never queues unbounded frames in RAM.
- Exposes /api/system for live infrastructure observability (Redis memory, Spark backpressure
  & RSS, Generator throughput/drops, Data Lake footprint, active WebSocket clients).
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
from contextlib import asynccontextmanager
from typing import Any

import httpx
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from datetime import date as date_type

from backfill_service import (
    backfill_settings,
    get_backfill_status,
    sync_missing_to_mssql,
    wait_for_mssql_schema,
)
from history_service import (
    load_districts_metadata,
    london_now,
    query_historical_data,
    resolve_date_range,
)
from mssql_reader import (
    get_storage_summary,
    query_saved_alerts,
    query_saved_snapshots,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("backend")

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
METADATA_PATH = os.getenv("METADATA_PATH", "/data/metadata/london_districts.json")
LAKE_DIR = os.getenv("LAKE_DIR", "/data/lake")
MAX_EVENT_RATE = int(os.getenv("MAX_EVENT_RATE", "25000"))
WS_MAX_CLIENTS = int(os.getenv("WS_MAX_CLIENTS", "200"))
WS_SEND_TIMEOUT_SEC = float(os.getenv("WS_SEND_TIMEOUT_SEC", "2.0"))
CORS_ORIGINS = [
    o.strip()
    for o in os.getenv(
        "CORS_ORIGINS",
        "http://localhost:3000,http://127.0.0.1:3000,http://localhost:5173,http://127.0.0.1:5173",
    ).split(",")
    if o.strip()
]

REDIS_PUBSUB_CHANNEL = "smartcity:live_updates"
REDIS_LATEST_KEY = "smartcity:latest_state"
REDIS_SOURCES_KEY = "smartcity:api_sources"
REDIS_RATE_KEY = "smartcity:control:rate"
REDIS_ANOMALY_KEY = "smartcity:control:anomaly"
REDIS_INFRA_SPARK_KEY = "smartcity:infra:spark"
REDIS_INFRA_GEN_KEY = "smartcity:infra:generator"
REDIS_INTERNET_KEY = "smartcity:infra:internet"
REDIS_HISTORY_CACHE_PREFIX = "smartcity:history:v3:"


class ConnectionManager:
    def __init__(self, max_clients: int = WS_MAX_CLIENTS, send_timeout: float = WS_SEND_TIMEOUT_SEC) -> None:
        self.active: dict[WebSocket, asyncio.Lock] = {}
        self.max_clients = max_clients
        self.send_timeout = send_timeout
        self.dropped_slow_clients = 0
        self.coalesced_frames = 0
        self._latest_frame: str | None = None
        self._frame_event = asyncio.Event()

    async def connect(self, ws: WebSocket) -> bool:
        if len(self.active) >= self.max_clients:
            await ws.close(code=1013, reason="Server busy: max WebSocket clients reached")
            return False
        await ws.accept()
        self.active[ws] = asyncio.Lock()
        return True

    def disconnect(self, ws: WebSocket) -> None:
        self.active.pop(ws, None)

    async def send_personal(self, ws: WebSocket, message: str) -> bool:
        lock = self.active.get(ws)
        if lock is None:
            return False
        try:
            async with lock:
                await asyncio.wait_for(ws.send_text(message), timeout=self.send_timeout)
            return True
        except Exception:
            self.active.pop(ws, None)
            return False

    def enqueue_frame(self, message: str) -> None:
        """Keep only the freshest snapshot if broadcasters are mid-flush (O(1) RAM)."""
        if self._latest_frame is not None:
            self.coalesced_frames += 1
        self._latest_frame = message
        self._frame_event.set()

    async def _send_one(self, ws: WebSocket, lock: asyncio.Lock, message: str) -> WebSocket | None:
        try:
            async with lock:
                await asyncio.wait_for(ws.send_text(message), timeout=self.send_timeout)
            return None
        except Exception:
            return ws

    async def _close_evicted(self, ws: WebSocket) -> None:
        try:
            await asyncio.wait_for(ws.close(code=1001), timeout=1.0)
        except Exception:
            pass

    async def broadcast(self, message: str) -> None:
        targets = list(self.active.items())
        if not targets:
            return
        results = await asyncio.gather(
            *(self._send_one(ws, lock, message) for ws, lock in targets),
            return_exceptions=True,
        )
        evicted: list[WebSocket] = []
        for item in results:
            if isinstance(item, WebSocket):
                self.active.pop(item, None)
                self.dropped_slow_clients += 1
                evicted.append(item)
        if evicted:
            await asyncio.gather(
                *(self._close_evicted(ws) for ws in evicted),
                return_exceptions=True,
            )

    async def broadcaster_loop(self) -> None:
        while True:
            try:
                await self._frame_event.wait()
                self._frame_event.clear()
                frame = self._latest_frame
                self._latest_frame = None
                if frame:
                    await self.broadcast(frame)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning("Broadcaster loop error: %s", exc)
                await asyncio.sleep(0.2)


manager = ConnectionManager()
redis_client: aioredis.Redis | None = None
history_http_client: httpx.AsyncClient | None = None
pubsub_task: asyncio.Task[None] | None = None
broadcaster_task: asyncio.Task[None] | None = None
backfill_task: asyncio.Task[None] | None = None


async def _clear_history_cache() -> int:
    if redis_client is None:
        return 0
    cleared = 0
    try:
        keys: list[str] = []
        async for key in redis_client.scan_iter(match=f"{REDIS_HISTORY_CACHE_PREFIX}*"):
            keys.append(key)
        if keys:
            cleared = await redis_client.delete(*keys)
    except Exception as exc:
        logger.debug("Non-fatal Redis history cache clear warning: %s", exc)
    return cleared


async def auto_backfill_loop() -> None:
    """On startup, backfill missing past hours from official historical APIs into MSSQL."""
    cfg = backfill_settings()
    if not cfg["auto_enabled"]:
        logger.info("Automatic MSSQL backfill disabled via MSSQL_AUTO_BACKFILL_ENABLED=false")
        return

    try:
        schema_ready = await wait_for_mssql_schema(max_wait_sec=60.0)
        if not schema_ready:
            logger.info("MSSQL schema not ready within 60s; skipping initial auto-backfill.")
            return

        res = await sync_missing_to_mssql(
            metadata_path=METADATA_PATH,
            hours=cfg["auto_hours"],
            source_mode="auto",
            include_districts=True,
            trigger="startup",
            http_client=history_http_client,
        )
        if res.get("total_rows_inserted", 0) > 0:
            await _clear_history_cache()
    except asyncio.CancelledError:
        return
    except Exception as exc:
        logger.warning("Non-fatal auto-backfill startup warning: %s", exc)


async def redis_listener() -> None:
    """Subscribe to Redis Pub/Sub on a dedicated no-read-timeout connection."""
    while True:
        sub_client = None
        pubsub = None
        try:
            sub_client = aioredis.Redis(
                host=REDIS_HOST,
                port=REDIS_PORT,
                decode_responses=True,
                socket_connect_timeout=5,
                socket_timeout=None,
                socket_keepalive=True,
                health_check_interval=15,
            )
            pubsub = sub_client.pubsub()
            await pubsub.subscribe(REDIS_PUBSUB_CHANNEL)
            logger.info("Subscribed to Redis channel %s", REDIS_PUBSUB_CHANNEL)
            async for msg in pubsub.listen():
                if msg.get("type") == "message" and msg.get("data"):
                    manager.enqueue_frame(msg["data"])
        except asyncio.CancelledError:
            if pubsub is not None:
                try:
                    await pubsub.unsubscribe(REDIS_PUBSUB_CHANNEL)
                    await pubsub.aclose()
                except Exception:
                    pass
            if sub_client is not None:
                try:
                    await sub_client.aclose()
                except Exception:
                    pass
            break
        except Exception as exc:
            logger.warning("Redis pubsub reconnecting after error: %s", exc)
            if pubsub is not None:
                try:
                    await pubsub.aclose()
                except Exception:
                    pass
            if sub_client is not None:
                try:
                    await sub_client.aclose()
                except Exception:
                    pass
            await asyncio.sleep(2.0)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global redis_client, history_http_client, pubsub_task, broadcaster_task, backfill_task
    pool = aioredis.ConnectionPool(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        max_connections=50,
        socket_connect_timeout=5,
        socket_timeout=5,
        retry_on_timeout=True,
        health_check_interval=15,
    )
    redis_client = aioredis.Redis(connection_pool=pool)
    history_http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(8.0, connect=4.0),
        follow_redirects=True,
        limits=httpx.Limits(max_connections=24, max_keepalive_connections=12),
    )
    broadcaster_task = asyncio.create_task(manager.broadcaster_loop())
    pubsub_task = asyncio.create_task(redis_listener())
    backfill_task = asyncio.create_task(auto_backfill_loop())
    yield
    bg_tasks = [t for t in (pubsub_task, broadcaster_task, backfill_task) if t is not None]
    for task in bg_tasks:
        task.cancel()
    if bg_tasks:
        await asyncio.gather(*bg_tasks, return_exceptions=True)
    if history_http_client is not None:
        await history_http_client.aclose()
        history_http_client = None
    if redis_client is not None:
        await redis_client.aclose()
        redis_client = None
    await pool.aclose()
    pubsub_task = None
    broadcaster_task = None
    backfill_task = None


app = FastAPI(
    title="London Smart City Real-Time Platform API",
    version="2.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["*"],
)


class RateRequest(BaseModel):
    rate: int = Field(..., ge=10, le=MAX_EVENT_RATE, description="Target events per second")


VALID_ANOMALY_DOMAINS = ("traffic", "weather", "air_quality", "energy")
DEFAULT_FACTOR_SUBTYPES: dict[str, str] = {
    "traffic": "low",
    "weather": "wind",
    "air_quality": "high",
    "energy": "high",
}
VALID_FACTOR_SUBTYPES: dict[str, tuple[str, ...]] = {
    "traffic": ("default", "low"),
    "weather": ("default", "wind", "heat", "cold"),
    "air_quality": ("default", "high"),
    "energy": ("default", "high", "low"),
}


VALID_POLLUTANTS = ("auto", "pm2_5", "pm10", "no2", "ozone")


class AnomalyFactor(BaseModel):
    domain: str = Field(..., pattern="^(traffic|weather|air_quality|energy)$")
    severity: str | None = Field(default=None, pattern="^(warning|critical)$")
    subtype: str = Field(default="default", pattern="^(default|low|high|wind|heat|cold)$")
    value: float | None = Field(default=None, description="Optional explicit metric value to inject")
    roads: list[str] | None = Field(default=None, description="Optional TfL corridor names for traffic")
    pollutant: str | None = Field(default=None, pattern="^(auto|pm2_5|pm10|no2|ozone)$")


class AnomalyRequest(BaseModel):
    domain: str | None = Field(default=None, pattern="^(traffic|weather|air_quality|energy)$")
    domains: list[str] | None = Field(default=None)
    factors: list[AnomalyFactor] | None = Field(default=None)
    district_id: str | None = Field(default=None)
    district_ids: list[str] | None = Field(default=None)
    duration_sec: int = Field(default=20, ge=5, le=120)
    severity: str = Field(default="critical", pattern="^(warning|critical)$")
    scenario_name: str | None = Field(default=None, max_length=80)


class BackfillRequest(BaseModel):
    start_date: str | None = Field(default=None, description="Start date (YYYY-MM-DD)")
    end_date: str | None = Field(default=None, description="End date (YYYY-MM-DD)")
    hours: int | None = Field(default=None, ge=1, le=744, description="Shortcut: sync last N hours")
    source_mode: str = Field(default="auto", pattern="^(auto|api_only)$")
    include_districts: bool = Field(default=True, description="Also fill 32 boroughs in bolge_olcumleri")
    allow_traffic_model: bool | None = Field(
        default=None,
        description="Override MSSQL_BACKFILL_ALLOW_TRAFFIC_MODEL (default: false -> real traffic only)",
    )


def _require_redis() -> aioredis.Redis:
    if redis_client is None:
        raise HTTPException(status_code=503, detail="Redis client not initialized")
    return redis_client


def _safe_json_loads(raw: Any, default: Any = None) -> Any:
    if not raw:
        return default
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", errors="replace")
    try:
        return json.loads(raw)
    except (TypeError, json.JSONDecodeError) as exc:
        logger.warning("Ignoring malformed JSON payload in Redis: %s", exc)
        return default


def _safe_int(raw: Any, default: int = 10) -> int:
    if raw is None or raw == "":
        return default
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8", errors="replace")
    try:
        return int(float(raw))
    except (TypeError, ValueError):
        return default


@app.get("/api/health")
async def health() -> JSONResponse:
    redis_ok = False
    if redis_client:
        try:
            redis_ok = await redis_client.ping()
        except Exception:
            redis_ok = False
    body = {
        "status": "ok" if redis_ok else "degraded",
        "redis": redis_ok,
        "clients": len(manager.active),
        "max_clients": manager.max_clients,
    }
    return JSONResponse(content=body, status_code=200 if redis_ok else 503)


@app.get("/api/system")
async def system_status() -> dict[str, Any]:
    """Live infrastructure health & resource telemetry across Redis, Spark, Generator, and Backend."""
    r = _require_redis()
    try:
        mem_info, raw_spark, raw_gen = await asyncio.gather(
            r.info("memory"),
            r.get(REDIS_INFRA_SPARK_KEY),
            r.get(REDIS_INFRA_GEN_KEY),
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}") from exc

    try:
        mssql_info = await asyncio.to_thread(get_storage_summary)
    except Exception as exc:
        logger.warning("MSSQL storage summary check failed: %s", exc)
        mssql_info = {"enabled": True, "healthy": False, "error": str(exc)}

    used_mb = round(float(mem_info.get("used_memory", 0)) / (1024 * 1024), 2)
    max_mb = round(float(mem_info.get("maxmemory", 0)) / (1024 * 1024), 2)
    spark_info = _safe_json_loads(raw_spark)
    gen_info = _safe_json_loads(raw_gen)

    overall = "healthy"
    if spark_info and spark_info.get("status") == "backpressure":
        overall = "backpressure"
    elif (spark_info and spark_info.get("status") == "elevated") or (gen_info and gen_info.get("status") != "healthy"):
        overall = "elevated"

    return {
        "status": overall,
        "redis": {
            "used_memory_mb": used_mb,
            "max_memory_mb": max_mb,
            "usage_pct": round((used_mb / max_mb) * 100.0, 1) if max_mb > 0 else 0.0,
        },
        "spark": spark_info,
        "generator": gen_info,
        "mssql": mssql_info,
        "backfill": get_backfill_status(),
        "backend": {
            "active_ws_clients": len(manager.active),
            "max_ws_clients": manager.max_clients,
            "dropped_slow_clients": manager.dropped_slow_clients,
            "coalesced_frames": manager.coalesced_frames,
            "max_event_rate": MAX_EVENT_RATE,
        },
    }


@app.get("/api/sources")
async def get_sources() -> dict[str, Any]:
    r = _require_redis()
    try:
        raw, raw_rate, raw_anom, raw_inet = await asyncio.gather(
            r.get(REDIS_SOURCES_KEY),
            r.get(REDIS_RATE_KEY),
            r.get(REDIS_ANOMALY_KEY),
            r.get(REDIS_INTERNET_KEY),
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}") from exc

    sources = _safe_json_loads(raw, {})
    rate = _safe_int(raw_rate, 10)
    active_anom = _safe_json_loads(raw_anom)
    if active_anom and active_anom.get("expires_at", 0) <= time.time():
        active_anom = None
    inet_info = _safe_json_loads(raw_inet)
    internet_online = True if inet_info is None else bool(inet_info.get("online", True))
    return {
        "city": "London, United Kingdom",
        "target_rate": rate,
        "max_rate": MAX_EVENT_RATE,
        "active_anomaly": active_anom,
        "internet_online": internet_online,
        "sources": sources,
    }


@app.get("/api/state")
async def get_latest_state() -> dict[str, Any]:
    r = _require_redis()
    try:
        raw_state, raw_sources, raw_rate, raw_inet = await asyncio.gather(
            r.get(REDIS_LATEST_KEY),
            r.get(REDIS_SOURCES_KEY),
            r.get(REDIS_RATE_KEY),
            r.get(REDIS_INTERNET_KEY),
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}") from exc

    inet_info = _safe_json_loads(raw_inet)
    internet_online = True if inet_info is None else bool(inet_info.get("online", True))
    return {
        "state": _safe_json_loads(raw_state),
        "sources": _safe_json_loads(raw_sources, {}),
        "target_rate": _safe_int(raw_rate, 10),
        "internet_online": internet_online,
    }


@app.post("/api/control/rate")
async def set_rate(req: RateRequest) -> dict[str, Any]:
    r = _require_redis()
    try:
        await r.set(REDIS_RATE_KEY, str(req.rate))
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}") from exc
    logger.info("Updated target stream rate to %d ev/s", req.rate)
    return {"ok": True, "target_rate": req.rate}


def _valid_district_ids() -> set[str]:
    return {str(d["district_id"]) for d in load_districts_metadata(METADATA_PATH)}


@app.post("/api/control/anomaly")
async def trigger_anomaly(req: AnomalyRequest) -> dict[str, Any]:
    r = _require_redis()
    valid_ids = _valid_district_ids()

    normalized_factors: list[dict[str, Any]] = []
    seen_domains: set[str] = set()
    if req.factors:
        for f in req.factors:
            if f.domain in seen_domains:
                continue
            allowed_subtypes = VALID_FACTOR_SUBTYPES.get(f.domain, ("default",))
            if f.subtype not in allowed_subtypes:
                raise HTTPException(
                    status_code=400,
                    detail=f"Invalid subtype '{f.subtype}' for domain '{f.domain}'",
                )
            seen_domains.add(f.domain)
            eff_subtype = DEFAULT_FACTOR_SUBTYPES[f.domain] if f.subtype == "default" else f.subtype
            factor_entry: dict[str, Any] = {
                "domain": f.domain,
                "severity": f.severity or req.severity,
                "subtype": eff_subtype,
            }
            if f.value is not None:
                val = f.value
                if not math.isfinite(val):
                    raise HTTPException(
                        status_code=422,
                        detail=f"Invalid non-finite value for domain '{f.domain}'",
                    )
                factor_entry["value"] = val
            if f.domain == "traffic" and f.roads:
                clean_roads = list(dict.fromkeys(r_name.strip() for r_name in f.roads if r_name and r_name.strip()))[:6]
                if clean_roads:
                    factor_entry["roads"] = clean_roads
            if f.domain == "air_quality" and f.pollutant and f.pollutant != "auto":
                factor_entry["pollutant"] = f.pollutant
            normalized_factors.append(factor_entry)
    elif req.domains:
        for dom in req.domains:
            if dom not in VALID_ANOMALY_DOMAINS:
                raise HTTPException(status_code=422, detail=f"Invalid domain: {dom}")
            if dom in seen_domains:
                continue
            seen_domains.add(dom)
            normalized_factors.append(
                {
                    "domain": dom,
                    "severity": req.severity,
                    "subtype": DEFAULT_FACTOR_SUBTYPES[dom],
                }
            )
    elif req.domain:
        normalized_factors.append(
            {
                "domain": req.domain,
                "severity": req.severity,
                "subtype": DEFAULT_FACTOR_SUBTYPES[req.domain],
            }
        )
    else:
        raise HTTPException(status_code=422, detail="At least one domain or factor is required")

    if req.district_ids:
        raw_dids = [d.strip() for d in req.district_ids if d.strip()]
        if not raw_dids:
            raw_dids = ["westminster"]
        if "all" in raw_dids:
            normalized_district_ids = ["all"]
            primary_district_id = "all"
        else:
            normalized_district_ids = list(dict.fromkeys(raw_dids))
            if valid_ids:
                unknown = [d for d in normalized_district_ids if d not in valid_ids]
                if unknown:
                    raise HTTPException(status_code=400, detail=f"Unknown district_id: {unknown[0]}")
            primary_district_id = (
                normalized_district_ids[0] if len(normalized_district_ids) == 1 else "multi"
            )
    else:
        did = (req.district_id or "westminster").strip()
        if did != "all" and valid_ids and did not in valid_ids:
            raise HTTPException(status_code=400, detail=f"Unknown district_id: {did}")
        normalized_district_ids = [did]
        primary_district_id = did

    domains = [f["domain"] for f in normalized_factors]
    severities = {f["severity"] for f in normalized_factors}
    overall_severity = "critical" if "critical" in severities else "warning"
    payload = {
        "test_id": f"t-{int(time.time() * 1000)}",
        "domain": domains[0] if len(domains) == 1 else "multi",
        "domains": domains,
        "factors": normalized_factors,
        "district_id": primary_district_id,
        "district_ids": normalized_district_ids,
        "severity": overall_severity,
        "scenario_name": (req.scenario_name or "").strip() or None,
        "expires_at": time.time() + req.duration_sec + 4.0,
        "duration_sec": req.duration_sec,
    }
    try:
        await r.set(REDIS_ANOMALY_KEY, json.dumps(payload), ex=req.duration_sec + 12)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}") from exc
    logger.info(
        "Triggered %ds %s test anomaly: domains=%s districts=%s scenario=%s",
        req.duration_sec,
        overall_severity,
        ",".join(domains),
        ",".join(normalized_district_ids),
        payload["scenario_name"] or "-",
    )
    return {"ok": True, "anomaly": payload}


@app.delete("/api/control/anomaly")
async def stop_anomaly() -> dict[str, Any]:
    r = _require_redis()
    try:
        deleted = await r.delete(REDIS_ANOMALY_KEY)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}") from exc
    logger.info("Stopped active test anomaly (deleted=%d)", deleted)
    return {"ok": True, "stopped": deleted > 0}


@app.get("/api/districts")
async def list_districts() -> dict[str, Any]:
    """Return the 32 Greater London boroughs for selectors and filters."""
    districts = load_districts_metadata(METADATA_PATH)
    return {
        "count": len(districts),
        "districts": [
            {
                "district_id": d["district_id"],
                "district_name": d["district_name"],
                "zone_type": d.get("zone_type", "urban"),
                "free_flow_kmh": d.get("free_flow_kmh"),
                "tfl_corridors": d.get("tfl_corridors", []),
            }
            for d in districts
        ],
    }


@app.get("/api/history")
async def get_history(
    date: str | None = Query(default=None, description="Single date (YYYY-MM-DD), e.g. 5 days ago"),
    start_date: str | None = Query(default=None, description="Range start date (YYYY-MM-DD)"),
    end_date: str | None = Query(default=None, description="Range end date (YYYY-MM-DD)"),
    days_ago: int | None = Query(default=None, ge=0, le=365, description="Shortcut: exact day N days ago"),
    district_id: str = Query(default="all", description="'all' or a London borough district_id"),
    granularity: str = Query(default="auto", pattern="^(auto|hourly|daily)$"),
    refresh: bool = Query(default=False, description="Bypass Redis cache"),
) -> dict[str, Any]:
    """Query historical London traffic, weather, air quality & energy data.

    Prioritizes archived Spark Parquet Data Lake partitions and seamlessly backfills
    missing hours from official zero-key historical APIs (Open-Meteo, Elexon BMRS, NESO).
    """
    today_lon = london_now().date()
    try:
        s_date, e_date = resolve_date_range(
            single_date=date,
            start_date=start_date,
            end_date=end_date,
            days_ago=days_ago,
            today=today_lon,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    valid_ids = _valid_district_ids()
    if district_id != "all" and valid_ids and district_id not in valid_ids:
        raise HTTPException(status_code=400, detail=f"Unknown district_id: {district_id}")

    days_count = (e_date - s_date).days + 1
    eff_granularity = ("daily" if days_count > 7 else "hourly") if granularity == "auto" else granularity
    cache_key = f"{REDIS_HISTORY_CACHE_PREFIX}{s_date.isoformat()}:{e_date.isoformat()}:{district_id}:{eff_granularity}"
    r = redis_client

    latest_state: dict[str, Any] | None = None
    if r is not None:
        try:
            if not refresh:
                cached = await r.get(cache_key)
                if cached:
                    payload = json.loads(cached)
                    payload["cached"] = True
                    return payload
            raw_latest = await r.get(REDIS_LATEST_KEY)
            if raw_latest:
                latest_state = json.loads(raw_latest)
        except Exception as exc:
            logger.debug("Non-fatal Redis history cache read warning: %s", exc)

    try:
        payload = await query_historical_data(
            lake_dir=LAKE_DIR,
            metadata_path=METADATA_PATH,
            start_date=s_date.isoformat(),
            end_date=e_date.isoformat(),
            district_id=district_id,
            granularity=eff_granularity,
            latest_state=latest_state,
            http_client=history_http_client,
            bypass_api_cache=refresh,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Historical query failed: %s", exc)
        raise HTTPException(status_code=500, detail="Historical data query failed") from exc

    payload["cached"] = False
    if r is not None:
        ttl_sec = 300 if e_date >= today_lon else 3600
        try:
            await r.set(cache_key, json.dumps(payload, separators=(",", ":")), ex=ttl_sec)
        except Exception as exc:
            logger.debug("Non-fatal Redis history cache write warning: %s", exc)

    return payload


@app.get("/api/storage/summary")
async def storage_summary() -> dict[str, Any]:
    """Return persistent MSSQL database health, table row counts, and time span."""
    return await asyncio.to_thread(get_storage_summary)


@app.get("/api/storage/snapshots")
async def storage_snapshots(
    domain: str | None = Query(default=None, pattern="^(traffic|weather|air_quality|energy)$"),
    district_id: str = Query(default="all"),
    start_date: str | None = Query(default=None, description="YYYY-MM-DD"),
    end_date: str | None = Query(default=None, description="YYYY-MM-DD"),
    limit: int = Query(default=100, ge=1, le=1000),
) -> dict[str, Any]:
    """Query permanently stored city or district measurements from MSSQL."""
    try:
        s_date = date_type.fromisoformat(start_date) if start_date else None
        e_date = date_type.fromisoformat(end_date) if end_date else None
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid date format: {exc}") from exc
    if s_date and e_date and s_date > e_date:
        raise HTTPException(status_code=400, detail="start_date cannot be after end_date")

    rows = await asyncio.to_thread(
        query_saved_snapshots,
        domain=domain,
        district_id=district_id,
        start_date=s_date,
        end_date=e_date,
        limit=limit,
    )
    return {"count": len(rows), "district_id": district_id, "domain": domain, "items": rows}


@app.get("/api/storage/alerts")
async def storage_alerts(
    domain: str | None = Query(default=None, pattern="^(traffic|weather|air_quality|energy|composite)$"),
    district_id: str | None = Query(default=None),
    severity: str | None = Query(default=None, pattern="^(warning|critical)$"),
    status: str | None = Query(default=None, pattern="^(active|resolved)$"),
    limit: int = Query(default=100, ge=1, le=500),
) -> dict[str, Any]:
    """Query permanently stored anomaly alerts from MSSQL."""
    rows = await asyncio.to_thread(
        query_saved_alerts,
        domain=domain,
        district_id=district_id,
        severity=severity,
        status=status,
        limit=limit,
    )
    return {"count": len(rows), "items": rows}


@app.get("/api/storage/backfill/status")
async def storage_backfill_status() -> dict[str, Any]:
    """Return MSSQL historical API backfill configuration and last run stats."""
    return get_backfill_status()


@app.post("/api/storage/backfill")
async def trigger_storage_backfill(req: BackfillRequest | None = None) -> dict[str, Any]:
    """Backfill missing past hours from official historical Open APIs into MSSQL."""
    body = req or BackfillRequest()
    try:
        result = await sync_missing_to_mssql(
            metadata_path=METADATA_PATH,
            start_date=body.start_date,
            end_date=body.end_date,
            hours=body.hours,
            source_mode=body.source_mode,
            include_districts=body.include_districts,
            allow_traffic_model=body.allow_traffic_model,
            trigger="manual",
            http_client=history_http_client,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception("Manual MSSQL backfill failed: %s", exc)
        raise HTTPException(status_code=500, detail="MSSQL backfill failed") from exc

    if result.get("total_rows_inserted", 0) > 0:
        result["cache_keys_cleared"] = await _clear_history_cache()
    else:
        result["cache_keys_cleared"] = 0
    return result


@app.websocket("/ws/live")
async def websocket_live(ws: WebSocket) -> None:
    accepted = await manager.connect(ws)
    if not accepted:
        return
    try:
        if redis_client:
            try:
                latest = await redis_client.get(REDIS_LATEST_KEY)
                if isinstance(latest, (bytes, bytearray)):
                    latest = latest.decode("utf-8", errors="replace")
                if isinstance(latest, str) and latest:
                    await manager.send_personal(ws, latest)
            except Exception:
                pass
        while ws in manager.active:
            try:
                await asyncio.wait_for(ws.receive_text(), timeout=30.0)
            except asyncio.TimeoutError:
                sent = await manager.send_personal(
                    ws,
                    json.dumps({"type": "heartbeat", "ts": time.time()}, separators=(",", ":")),
                )
                if not sent:
                    break
    except WebSocketDisconnect:
        manager.disconnect(ws)
    except Exception:
        manager.disconnect(ws)
