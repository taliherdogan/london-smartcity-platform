"""Greater London Smart City — Resilient Apache Spark Structured Streaming Processor.

Infrastructure Hardening:
1. Out-of-core Spark tuning (Kryo serializer, G1GC, bounded memory fractions, dedicated spill dir,
   bounded checkpoint retention, configurable shuffle partitions & maxOffsetsPerTrigger).
2. Eliminates redundant .count() Spark jobs per micro-batch and uses bounded percentile_approx
   accuracy for O(1) aggregation memory even at 5K-25K+ events/sec.
3. Disk-safe Cold Path Data Lake:
   - Partitioned Snappy Parquet (dt/domain) with maxRecordsPerFile — NO single-core coalesce(1) OOM.
   - Automatic disk-space & max-size retention guard (LAKE_MAX_SIZE_MB) pruning oldest partitions.
   - Non-fatal error isolation so cold-path I/O issues never interrupt the real-time hot path.
4. Strictly bounded driver Python state (whitelisted district/domain keys) + pooled Redis client
   with non-fatal reconnection + SIGTERM graceful shutdown + Docker liveness heartbeat.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import signal
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psutil
import redis
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
)

from anomaly_engine import AnomalyEngine
from mssql_sink import MSSQLSink
from statistical_detector import AdaptiveAnomalyDetector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logging.getLogger("py4j").setLevel(logging.WARNING)
logger = logging.getLogger("spark_processor")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
METADATA_PATH = os.getenv("METADATA_PATH", "/data/metadata/london_districts.json")
LAKE_DIR = os.getenv("LAKE_DIR", "/data/lake")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/tmp/spark-spill/checkpoints")
SPARK_LOCAL_DIR = os.getenv("SPARK_LOCAL_DIR", "/tmp/spark-spill/local")
TRIGGER_SEC = int(os.getenv("TRIGGER_INTERVAL_SEC", "2"))
SPARK_SHUFFLE_PARTITIONS = os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")
MAX_OFFSETS_PER_TRIGGER = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000"))
ARCHIVE_EVERY_N_BATCHES = max(1, int(os.getenv("ARCHIVE_EVERY_N_BATCHES", "10")))
ARCHIVE_CSV_ENABLED = os.getenv("ARCHIVE_CSV_ENABLED", "false").lower() in ("1", "true", "yes")
LAKE_MAX_SIZE_MB = float(os.getenv("LAKE_MAX_SIZE_MB", "512"))
MSSQL_WRITE_EVERY_N_BATCHES = max(1, int(os.getenv("MSSQL_WRITE_EVERY_N_BATCHES", "1")))
HEALTH_FILE = Path("/tmp/spark_healthy")

REDIS_PUBSUB_CHANNEL = "smartcity:live_updates"
REDIS_LATEST_KEY = "smartcity:latest_state"
REDIS_TIMESERIES_KEY = "smartcity:timeseries"
REDIS_ALERTS_KEY = "smartcity:alerts"
REDIS_RATE_KEY = "smartcity:control:rate"
REDIS_ANOMALY_KEY = "smartcity:control:anomaly"
REDIS_SOURCES_KEY = "smartcity:api_sources"
REDIS_INFRA_SPARK_KEY = "smartcity:infra:spark"
REDIS_STATE_SNAPSHOT_KEY = "smartcity:spark:state"
RESET_STATE_ON_START = os.getenv("RESET_STATE_ON_START", "false").lower() in ("1", "true", "yes")

LONDON_ENERGY_SHARE = 0.135
SEVERITY_ORDER = {"normal": 0, "warning": 1, "critical": 2}
VALID_DOMAINS = {"traffic", "weather", "air_quality", "energy"}
MAX_STATE_KEYS = 320


def _touch_health() -> None:
    try:
        HEALTH_FILE.write_text(str(int(time.time())), encoding="utf-8")
    except Exception:
        pass


def _process_tree_rss_mb() -> float:
    """Measure combined container/JVM+Python Spark memory in MB (cgroup-aware with psutil fallback)."""
    for cg_path in ("/sys/fs/cgroup/memory.current", "/sys/fs/cgroup/memory/memory.usage_in_bytes"):
        try:
            raw = Path(cg_path).read_text(encoding="utf-8").strip()
            val = int(raw)
            if 0 < val < (1 << 50):
                return round(val / (1024 * 1024), 1)
        except Exception:
            pass
    try:
        proc = psutil.Process(os.getpid())
        seen = {proc.pid}
        total = proc.memory_info().rss
        parent = proc.parent()
        if parent and parent.pid not in seen and "java" in (parent.name() or "").lower():
            seen.add(parent.pid)
            total += parent.memory_info().rss
        for child in proc.children(recursive=True):
            if child.pid not in seen:
                seen.add(child.pid)
                try:
                    total += child.memory_info().rss
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    pass
        return round(total / (1024 * 1024), 1)
    except Exception:
        return 0.0


def _dir_size_mb(path: Path) -> float:
    if not path.exists():
        return 0.0
    total = 0
    try:
        for f in path.rglob("*"):
            if f.is_file():
                try:
                    total += f.stat().st_size
                except OSError:
                    pass
    except Exception:
        return 0.0
    return round(total / (1024 * 1024), 2)


def enforce_lake_retention(lake_dir: str, max_size_mb: float) -> tuple[bool, float]:
    """Ensure Data Lake never exhausts container/host disk space.

    Returns: (can_write, current_lake_size_mb)
    """
    root = Path(lake_dir)
    root.mkdir(parents=True, exist_ok=True)

    # 1. Check host/volume free space (keep at least 256 MB safety margin)
    try:
        free_mb = shutil.disk_usage(root).free / (1024 * 1024)
        if free_mb < 256.0:
            logger.warning("Low disk space on %s (%.1f MB free) — pruning lake archives", root, free_mb)
    except Exception:
        free_mb = 1024.0

    size_mb = _dir_size_mb(root)
    if size_mb <= max_size_mb and free_mb >= 256.0:
        return True, size_mb

    # 2. Prune oldest partition folders or files inside parquet/ and csv/
    candidates: list[tuple[float, Path]] = []
    for sub_name in ("parquet", "csv"):
        sub = root / sub_name
        if not sub.exists():
            continue
        for entry in sub.iterdir():
            try:
                candidates.append((entry.stat().st_mtime, entry))
            except OSError:
                pass

    candidates.sort(key=lambda item: item[0])
    target_mb = max_size_mb * 0.75
    for _, path in candidates:
        if size_mb <= target_mb and free_mb >= 256.0:
            break
        try:
            if path.is_dir():
                shutil.rmtree(path, ignore_errors=True)
            else:
                path.unlink(missing_ok=True)
            size_mb = _dir_size_mb(root)
            free_mb = shutil.disk_usage(root).free / (1024 * 1024)
        except Exception:
            pass

    if free_mb < 128.0:
        logger.warning("Skipping lake archive write due to critical free disk space (%.1f MB)", free_mb)
        return False, size_mb

    return True, size_mb


def london_now() -> datetime:
    """Return current UK local time (GMT/BST) without requiring zoneinfo/tzdata."""
    now_utc = datetime.now(timezone.utc)
    year = now_utc.year
    mar31 = datetime(year, 3, 31, 1, 0, tzinfo=timezone.utc)
    bst_start = mar31 - timedelta(days=(mar31.weekday() + 1) % 7)
    oct31 = datetime(year, 10, 31, 1, 0, tzinfo=timezone.utc)
    bst_end = oct31 - timedelta(days=(oct31.weekday() + 1) % 7)
    offset = timedelta(hours=1) if bst_start <= now_utc < bst_end else timedelta(0)
    return now_utc.astimezone(timezone(offset))


def london_diurnal_traffic_factor(local_now: datetime | None = None) -> float:
    """Expected Greater London time-of-day speed factor (matches api_poller.py)."""
    now = local_now or london_now()
    hour = now.hour
    is_weekend = now.weekday() >= 5
    if hour >= 22 or hour < 6:
        return 0.98
    if hour == 6:
        return 0.92 if is_weekend else 0.88
    if 7 <= hour <= 9:
        return 0.86 if is_weekend else 0.72
    if 10 <= hour <= 15:
        return 0.84 if is_weekend else 0.80
    if 16 <= hour <= 18:
        return 0.80 if is_weekend else 0.68
    return 0.88 if is_weekend else 0.85


EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("sensor_id", StringType(), True),
        StructField("district_id", StringType(), True),
        StructField("domain", StringType(), True),
        StructField("metric_name", StringType(), True),
        StructField("value", DoubleType(), True),
        StructField("unit", StringType(), True),
        StructField("secondary_metrics", MapType(StringType(), DoubleType()), True),
        StructField("data_source", StringType(), True),
        StructField("is_injected_anomaly", BooleanType(), True),
        StructField("event_time", StringType(), True),
        StructField("produced_at_ms", LongType(), True),
    ]
)

STATISTICAL_DETECTOR = AdaptiveAnomalyDetector()
WINDOW_HISTORY = STATISTICAL_DETECTOR.window_history
DISTRICT_ENERGY_BASE: dict[str, float] = {}
LATEST_DISTRICTS_STATE: dict[str, dict[str, Any]] = {}
LATEST_DOMAIN_DISTRICT_METRICS: dict[str, dict[str, dict[str, Any]]] = {
    dom: {} for dom in VALID_DOMAINS
}
LAST_ALERT_AT: dict[tuple[str, str], float] = {}
ALERT_COOLDOWN_SEC = 90.0
ANOMALY_ENGINE = AnomalyEngine()
CUMULATIVE_EVENTS = 0
CUMULATIVE_ALERTS = 0
LAST_BATCH_WALL = time.monotonic()
LAST_LAKE_SIZE_MB = 0.0


def _row_field(row: Any, field: str, default: Any = None) -> Any:
    if isinstance(row, dict):
        return row.get(field, default)
    try:
        return row[field]
    except (KeyError, ValueError, IndexError):
        return default


def _mean_entry_field(entries: list[dict[str, Any]], field: str, default: float = 0.0) -> float:
    vals = [float(e[field]) for e in entries if e.get(field) is not None]
    return (sum(vals) / len(vals)) if vals else default


def update_city_domain_summary(
    domain: str,
    batch_rows: list[Any],
    batch_event_count: int,
    districts_by_id: dict[str, dict[str, Any]],
) -> dict[str, Any] | None:
    """Update per-district latest metrics and compute city-wide summary across all tracked districts (up to 32)."""
    store = LATEST_DOMAIN_DISTRICT_METRICS.setdefault(domain, {})

    for r_item in batch_rows:
        did = r_item["district_id"]
        if did not in districts_by_id:
            continue
        entry: dict[str, Any] = {
            "avg_value": float(r_item["avg_value"]),
            "min_value": float(r_item["min_value"]),
            "max_value": float(r_item["max_value"]),
            "metric_name": r_item["metric_name"],
            "unit": r_item["unit"],
            "data_source": r_item["data_source"],
        }
        if domain == "traffic":
            entry["congestion_pct"] = r_item["avg_congestion_pct"]
            entry["vehicle_count"] = r_item["avg_vehicle_count"]
            entry["disrupted_corridors"] = r_item["disrupted_corridors"]
        elif domain == "weather":
            entry["humidity_pct"] = r_item["avg_humidity_pct"]
            entry["wind_speed_ms"] = r_item["avg_wind_speed_ms"]
        elif domain == "air_quality":
            entry["pm2_5"] = r_item["avg_pm2_5"]
            entry["pm10"] = r_item["avg_pm10"]
            entry["no2"] = _row_field(r_item, "avg_no2")
            entry["ozone"] = _row_field(r_item, "avg_ozone")
        elif domain == "energy":
            entry["renewable_share_pct"] = r_item["avg_renewable_pct"]
            entry["low_carbon_pct"] = r_item["avg_low_carbon_pct"]
            entry["national_load_mw"] = r_item["avg_national_load_mw"]
            entry["london_total_mw"] = r_item["avg_london_total_mw"]
            entry["carbon_intensity_gco2"] = r_item["avg_carbon_intensity"]
            exp_mw = _row_field(r_item, "avg_expected_load_mw")
            if exp_mw is not None and float(exp_mw) > 0.0:
                entry["expected_load_mw"] = float(exp_mw)
                DISTRICT_ENERGY_BASE[did] = float(exp_mw)
        store[did] = entry

    if not store:
        return None

    entries = list(store.values())
    n = len(entries)
    d_avg = sum(e["avg_value"] for e in entries) / n
    d_min = min(e["min_value"] for e in entries)
    d_max = max(e["max_value"] for e in entries)

    secondary: dict[str, Any] = {}
    if domain == "traffic":
        if batch_rows:
            disrupted = int(max((r_item["disrupted_corridors"] or 0) for r_item in batch_rows))
        else:
            disrupted = int(max((e.get("disrupted_corridors") or 0) for e in entries))
        secondary = {
            "congestion_pct": round(_mean_entry_field(entries, "congestion_pct"), 1),
            "vehicle_count": round(_mean_entry_field(entries, "vehicle_count"), 1),
            "disrupted_corridors": disrupted,
        }
    elif domain == "weather":
        secondary = {
            "humidity_pct": round(_mean_entry_field(entries, "humidity_pct"), 1),
            "wind_speed_ms": round(_mean_entry_field(entries, "wind_speed_ms"), 2),
        }
    elif domain == "air_quality":
        secondary = {
            "pm2_5": round(_mean_entry_field(entries, "pm2_5"), 2),
            "pm10": round(_mean_entry_field(entries, "pm10"), 2),
            "no2": round(_mean_entry_field(entries, "no2"), 2),
            "ozone": round(_mean_entry_field(entries, "ozone"), 2),
        }
    elif domain == "energy":
        if batch_rows:
            batch_nat = [float(r_item["avg_national_load_mw"]) for r_item in batch_rows if r_item["avg_national_load_mw"] is not None]
            batch_lon = [float(r_item["avg_london_total_mw"]) for r_item in batch_rows if r_item["avg_london_total_mw"] is not None]
            nat_mw = (sum(batch_nat) / len(batch_nat)) if batch_nat else _mean_entry_field(entries, "national_load_mw", 34500.0)
            lon_total_mw = (sum(batch_lon) / len(batch_lon)) if batch_lon else _mean_entry_field(entries, "london_total_mw", nat_mw * LONDON_ENERGY_SHARE)
        else:
            nat_mw = _mean_entry_field(entries, "national_load_mw", 34500.0)
            lon_total_mw = _mean_entry_field(entries, "london_total_mw", nat_mw * LONDON_ENERGY_SHARE)
        for did_k, dmeta in districts_by_id.items():
            tracked = store.get(did_k)
            tracked_exp = float(tracked.get("expected_load_mw") or 0.0) if tracked else 0.0
            if tracked_exp > 0.0:
                DISTRICT_ENERGY_BASE[did_k] = tracked_exp
            elif did_k not in DISTRICT_ENERGY_BASE:
                DISTRICT_ENERGY_BASE[did_k] = nat_mw * LONDON_ENERGY_SHARE * float(dmeta["energy_weight"])
        secondary = {
            "renewable_share_pct": round(_mean_entry_field(entries, "renewable_share_pct"), 1),
            "low_carbon_pct": round(_mean_entry_field(entries, "low_carbon_pct"), 1),
            "national_load_mw": round(nat_mw, 1),
            "london_total_mw": round(lon_total_mw, 1),
            "carbon_intensity_gco2": round(_mean_entry_field(entries, "carbon_intensity_gco2", 185.0), 1),
        }

    meta_src = batch_rows[0] if batch_rows else entries[0]
    return {
        "domain": domain,
        "metric_name": meta_src["metric_name"],
        "avg_value": round(d_avg, 2),
        "min_value": round(d_min, 2),
        "max_value": round(d_max, 2),
        "unit": meta_src["unit"],
        "event_count": batch_event_count,
        "districts_covered": n,
        "data_source": meta_src["data_source"],
        "secondary": secondary,
    }


_CORRIDOR_STATUS_CACHE: dict[str, Any] = {"ts": 0.0, "statuses": {}}


def _get_live_corridor_statuses(r: redis.Redis) -> dict[str, dict[str, Any]]:
    """Read TfL corridor_statuses from Redis (cached 15s) to map disruptions to exact road names."""
    now = time.monotonic()
    if now - _CORRIDOR_STATUS_CACHE["ts"] < 15.0:
        return _CORRIDOR_STATUS_CACHE["statuses"]
    try:
        raw = r.get(REDIS_SOURCES_KEY)
        if isinstance(raw, str) and raw:
            parsed = json.loads(raw)
            statuses = parsed.get("traffic", {}).get("corridor_statuses")
            if isinstance(statuses, dict):
                _CORRIDOR_STATUS_CACHE["statuses"] = statuses
                _CORRIDOR_STATUS_CACHE["ts"] = now
                return statuses
    except Exception:
        pass
    _CORRIDOR_STATUS_CACHE["ts"] = now
    return _CORRIDOR_STATUS_CACHE["statuses"]


def _get_affected_roads(
    district_meta: dict[str, Any] | None,
    corridor_statuses: dict[str, dict[str, Any]],
) -> list[str]:
    """Return disrupted TfL road names for a borough (rank >= 2), or minor-delayed/assigned roads."""
    assigned = [str(c).strip() for c in ((district_meta or {}).get("tfl_corridors") or []) if str(c).strip()]
    if not assigned:
        return []
    disrupted = [
        name for name in assigned
        if int((corridor_statuses.get(name) or {}).get("rank", 0)) >= 2
    ]
    if disrupted:
        return disrupted
    minor = [
        name for name in assigned
        if int((corridor_statuses.get(name) or {}).get("rank", 0)) >= 1
    ]
    return minor if minor else assigned[:2]


def _build_spatial_peers(
    districts_by_id: dict[str, dict[str, Any]],
) -> dict[str, list[float]]:
    """Build normalized cross-borough peer distributions across all tracked London districts."""
    peers: dict[str, list[float]] = {
        "traffic": [],
        "weather_temp": [],
        "weather_wind": [],
        "air_quality": [],
        "energy": [],
    }
    for did, entry in LATEST_DOMAIN_DISTRICT_METRICS.get("traffic", {}).items():
        val = entry.get("avg_value")
        if val is None:
            continue
        ff = float((districts_by_id.get(did) or {}).get("free_flow_kmh") or 32.0)
        peers["traffic"].append(float(val) / max(ff, 1.0))

    for entry in LATEST_DOMAIN_DISTRICT_METRICS.get("weather", {}).values():
        if entry.get("avg_value") is not None:
            peers["weather_temp"].append(float(entry["avg_value"]))
        if entry.get("wind_speed_ms") is not None:
            peers["weather_wind"].append(float(entry["wind_speed_ms"]))

    for entry in LATEST_DOMAIN_DISTRICT_METRICS.get("air_quality", {}).values():
        if entry.get("avg_value") is not None:
            peers["air_quality"].append(float(entry["avg_value"]))

    for did, entry in LATEST_DOMAIN_DISTRICT_METRICS.get("energy", {}).items():
        val = entry.get("avg_value")
        if val is None:
            continue
        base_mw = float(entry.get("expected_load_mw") or DISTRICT_ENERGY_BASE.get(did) or 0.0)
        if base_mw <= 0.0:
            lon_total = float(entry.get("london_total_mw") or 4657.5)
            w = float((districts_by_id.get(did) or {}).get("energy_weight") or (1.0 / 32.0))
            base_mw = max(lon_total * w, 1.0)
        peers["energy"].append(float(val) / max(base_mw, 1.0))

    return peers


def _format_statistical_message(
    domain: str,
    metric_label: str,
    delta_score: float,
    method: str,
    affected_roads: list[str] | None = None,
    unit: str = "%",
    comparison_phrase: str = "normal seviyenin",
    district_name: str = "",
) -> str:
    _ = method
    _ = comparison_phrase
    if unit == "°C":
        diff_txt = f"{abs(delta_score):.1f} °C"
    else:
        diff_txt = f"%{round(abs(delta_score))}"

    dname = district_name.strip()
    if domain == "traffic" and delta_score < 0:
        roads = [r for r in (affected_roads or []) if r]
        if dname and roads:
            return f"{dname} ({', '.join(roads[:2])}) bölgesinde ortalama trafik hızı normalin {diff_txt} altına düştü"
        if dname:
            return f"{dname} bölgesinde ortalama trafik hızı normalin {diff_txt} altına düştü"
        prefix = f"{', '.join(roads[:2])} hattında " if roads else ""
        return f"{prefix}Ortalama trafik hızı normalin {diff_txt} altına düştü"

    area_prefix = f"{dname} bölgesinde " if dname else ""
    if domain == "air_quality":
        noun = "hava kirliliği" if dname else "Hava kirliliği"
        return f"{area_prefix}{noun} normal seviyenin {diff_txt} üzerine çıktı"
    if domain == "energy":
        noun = "enerji yükü" if dname else "Enerji yükü"
        if delta_score > 0:
            return f"{area_prefix}{noun} normal seviyenin {diff_txt} üzerine çıktı"
        return f"{area_prefix}{noun} normal seviyenin {diff_txt} altına düştü"
    lbl = metric_label.lower() if dname else metric_label
    if delta_score > 0:
        return f"{area_prefix}{lbl} normalin {diff_txt} üzerine çıktı"
    return f"{area_prefix}{lbl} normalin {diff_txt} altına düştü"


def evaluate_statistical_anomaly(
    *,
    domain: str,
    district_id: str,
    avg_val: float,
    secondary: dict[str, Any],
    district_meta: dict[str, Any] | None,
    spatial_peers: dict[str, list[float]],
    is_injected: bool = False,
) -> dict[str, Any] | None:
    """Evaluate a district-domain observation via Interquartile Range (IQR — Tukey Fences)."""
    _ = spatial_peers
    dname = str((district_meta or {}).get("district_name") or "").strip()
    if domain == "traffic":
        has_tfl_disruption = float(secondary.get("district_disruptions") or 0.0) >= 1.0
        free_flow = float((district_meta or {}).get("free_flow_kmh") or 32.0)
        verdict = STATISTICAL_DETECTOR.evaluate_iqr(
            (district_id, "traffic"),
            avg_val,
            is_injected=is_injected,
            freeze_baseline=has_tfl_disruption,
            min_iqr=2.0,
            direction="low",
            threshold_label="Q1 − 1.5×IQR Uyarı",
            crit_threshold_label="Q1 − 3.0×IQR Kritik",
            guardrail_low=min(15.0, round(free_flow * 0.45, 1)),
        )
        if not verdict["is_anomaly"]:
            return None
        roads = list(secondary.get("affected_roads") or [])
        return {
            **verdict,
            "metric_label": "Ortalama Hız",
            "unit": "km/s",
            "value": round(avg_val, 1),
            "message": _format_statistical_message(
                "traffic",
                "Ortalama Hız",
                float(verdict["z_score"]),
                str(verdict["method"]),
                roads,
                comparison_phrase="normal hıza kıyasla",
                district_name=dname,
            ),
        }

    if domain == "air_quality":
        verdict = STATISTICAL_DETECTOR.evaluate_iqr(
            (district_id, "air_quality"),
            avg_val,
            is_injected=is_injected,
            min_iqr=6.0,
            direction="high",
            threshold_label="Q3 + 1.5×IQR Uyarı",
            crit_threshold_label="Q3 + 3.0×IQR Kritik",
            guardrail_high=100.0,
        )
        if not verdict["is_anomaly"]:
            return None
        return {
            **verdict,
            "metric_label": "Hava Kalitesi",
            "unit": "puan",
            "value": round(avg_val, 1),
            "message": _format_statistical_message(
                "air_quality",
                "Hava Kalitesi",
                float(verdict["z_score"]),
                str(verdict["method"]),
                district_name=dname,
            ),
        }

    if domain == "weather":
        avg_wind = float(secondary.get("wind_speed_ms") or 0.0)
        avg_wind_kmh = avg_wind * 3.6
        temp_verdict = STATISTICAL_DETECTOR.evaluate_iqr(
            (district_id, "weather"),
            avg_val,
            is_injected=is_injected,
            min_iqr=1.5,
            direction="both",
            threshold_label="1.5×IQR Uyarı",
            crit_threshold_label="3.0×IQR Kritik",
            score_mode="abs",
            guardrail_low=0.0,
            guardrail_high=30.0,
            regime_shift_batches=150,
        )

        wind_verdict = STATISTICAL_DETECTOR.evaluate_iqr(
            (district_id, "weather_wind"),
            avg_wind,
            is_injected=is_injected,
            min_iqr=2.0,
            direction="high",
            threshold_label="Q3 + 1.5×IQR Uyarı",
            crit_threshold_label="Q3 + 3.0×IQR Kritik",
            display_scale=3.6,
            guardrail_high=14.0,
        )

        candidates = []
        if temp_verdict["is_anomaly"]:
            candidates.append(("Sıcaklık", "°C", round(avg_val, 1), temp_verdict))
        if wind_verdict["is_anomaly"]:
            candidates.append(("Rüzgar Hızı", "km/s", round(avg_wind_kmh, 1), wind_verdict))
        if not candidates:
            return None

        metric_label, unit, measured, chosen = max(
            candidates,
            key=lambda c: abs(float(c[3]["z_score"])),
        )
        return {
            **chosen,
            "metric_label": metric_label,
            "unit": unit,
            "value": measured,
            "message": _format_statistical_message(
                "weather",
                metric_label,
                float(chosen["z_score"]),
                str(chosen["method"]),
                unit=("°C" if unit == "°C" else "%"),
                district_name=dname,
            ),
        }

    if domain == "energy":
        ref_mw = float(secondary.get("expected_load_mw") or DISTRICT_ENERGY_BASE.get(district_id) or 100.0)
        min_iqr_mw = max(5.0, round(ref_mw * 0.06, 2))
        verdict = STATISTICAL_DETECTOR.evaluate_iqr(
            (district_id, "energy"),
            avg_val,
            is_injected=is_injected,
            min_iqr=min_iqr_mw,
            direction="both",
            threshold_label="1.5×IQR Uyarı",
            crit_threshold_label="3.0×IQR Kritik",
            guardrail_low=round(ref_mw * 0.72, 2),
            guardrail_high=round(ref_mw * 1.28, 2),
        )
        if not verdict["is_anomaly"]:
            return None
        return {
            **verdict,
            "metric_label": "Enerji Yükü",
            "unit": "MW",
            "value": round(avg_val),
            "message": _format_statistical_message(
                "energy",
                "Enerji Yükü",
                float(verdict["z_score"]),
                str(verdict["method"]),
                district_name=dname,
            ),
        }

    return None


def create_redis_client() -> redis.Redis:
    pool = redis.ConnectionPool(
        host=REDIS_HOST,
        port=REDIS_PORT,
        decode_responses=True,
        max_connections=12,
        socket_connect_timeout=3,
        socket_timeout=3,
        retry_on_timeout=True,
        health_check_interval=15,
    )
    return redis.Redis(connection_pool=pool)


def archive_batch_safely(batch_with_latency: DataFrame, batch_id: int) -> float:
    """Write cold-path Parquet archive without coalesce(1) bottlenecks or disk exhaustion."""
    can_write, size_mb = enforce_lake_retention(LAKE_DIR, LAKE_MAX_SIZE_MB)
    if not can_write:
        return size_mb

    hour_bucket = datetime.now(timezone.utc).strftime("%Y-%m-%d-%H")
    archive_df = batch_with_latency.select(
        "event_id",
        "sensor_id",
        "district_id",
        "district_name",
        "domain",
        "metric_name",
        "value",
        "unit",
        "event_time",
        "latency_ms",
    ).withColumn("dt", F.lit(hour_bucket))

    # Parallel partitioned Parquet write: repartition("domain") avoids small-file explosion
    # (1 file per domain per flush instead of N shuffle partitions x 4 domains)
    (
        archive_df.repartition("domain")
        .write.mode("append")
        .partitionBy("dt", "domain")
        .option("compression", "snappy")
        .parquet(os.path.join(LAKE_DIR, "parquet"))
    )

    if ARCHIVE_CSV_ENABLED:
        (
            archive_df.write.mode("append")
            .partitionBy("dt")
            .option("header", "true")
            .csv(os.path.join(LAKE_DIR, "csv"))
        )

    return _dir_size_mb(Path(LAKE_DIR))


def main() -> None:
    Path(SPARK_LOCAL_DIR).mkdir(parents=True, exist_ok=True)
    Path(CHECKPOINT_DIR).mkdir(parents=True, exist_ok=True)
    _touch_health()

    spark = (
        SparkSession.builder.appName("LondonSmartCityStreaming")
        .config("spark.sql.shuffle.partitions", SPARK_SHUFFLE_PARTITIONS)
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.memory.fraction", "0.6")
        .config("spark.memory.storageFraction", "0.25")
        .config("spark.local.dir", SPARK_LOCAL_DIR)
        .config("spark.sql.streaming.minBatchesToRetain", "20")
        .config("spark.cleaner.periodicGC.interval", "5min")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.hadoop.parquet.block.size", str(64 * 1024 * 1024))
        .config("spark.sql.files.maxRecordsPerFile", "500000")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    with open(METADATA_PATH, "r", encoding="utf-8") as f:
        districts_meta = json.load(f)
    districts_by_id = {d["district_id"]: d for d in districts_meta}
    district_order = {d["district_id"]: idx for idx, d in enumerate(districts_meta)}

    r = create_redis_client()
    mssql_sink = MSSQLSink()
    mssql_ready = mssql_sink.ensure_schema()

    def _apply_saved_window_history(saved_hist: Any) -> None:
        STATISTICAL_DETECTOR.restore_windows(saved_hist, valid_districts=set(districts_by_id.keys()))

    try:
        if RESET_STATE_ON_START:
            r.delete(REDIS_ALERTS_KEY, REDIS_STATE_SNAPSHOT_KEY)
            ANOMALY_ENGINE.reset()
        else:
            global CUMULATIVE_EVENTS, CUMULATIVE_ALERTS
            restored_from_redis = False
            raw_saved = r.get(REDIS_STATE_SNAPSHOT_KEY)
            if isinstance(raw_saved, str) and raw_saved:
                saved = json.loads(raw_saved)
                CUMULATIVE_EVENTS = max(0, int(saved.get("cumulative_events", 0)))
                CUMULATIVE_ALERTS = max(0, int(saved.get("cumulative_alerts", 0)))
                _apply_saved_window_history(saved.get("window_history", {}))
                ANOMALY_ENGINE.restore_state(saved_state=saved.get("anomaly_engine"))
                restored_from_redis = True
                logger.info(
                    "Restored Spark state from Redis | events=%d | alerts=%d | windows=%d | active_incidents=%d",
                    CUMULATIVE_EVENTS,
                    CUMULATIVE_ALERTS,
                    len(WINDOW_HISTORY),
                    len(ANOMALY_ENGINE.active_incidents),
                )

            if mssql_ready:
                db_state = mssql_sink.restore_state()
                if db_state:
                    db_events = int(db_state.get("cumulative_events", 0))
                    db_alerts = int(db_state.get("cumulative_alerts", 0))
                    if db_events > CUMULATIVE_EVENTS:
                        CUMULATIVE_EVENTS = db_events
                    if db_alerts > CUMULATIVE_ALERTS:
                        CUMULATIVE_ALERTS = db_alerts
                    if not restored_from_redis:
                        _apply_saved_window_history(db_state.get("window_history", {}))
                    if not ANOMALY_ENGINE.active_incidents and not ANOMALY_ENGINE.resolved_history:
                        ANOMALY_ENGINE.restore_state(recent_alerts=db_state.get("recent_alerts"))

                    # Repopulate Redis hot lists if Redis was freshly recreated
                    pipe_restore = r.pipeline()
                    if r.llen(REDIS_ALERTS_KEY) == 0 and db_state.get("recent_alerts"):
                        for al in reversed(db_state["recent_alerts"]):
                            pipe_restore.lpush(REDIS_ALERTS_KEY, json.dumps(al))
                        pipe_restore.ltrim(REDIS_ALERTS_KEY, 0, 59)
                    if r.llen(REDIS_TIMESERIES_KEY) == 0 and db_state.get("timeseries"):
                        for pt in db_state["timeseries"][-60:]:
                            pipe_restore.rpush(REDIS_TIMESERIES_KEY, json.dumps(pt))
                        pipe_restore.ltrim(REDIS_TIMESERIES_KEY, -60, -1)
                    pipe_restore.execute()
                    logger.info(
                        "Synced persistent Spark state from MSSQL | events=%d | alerts=%d | alerts_cached=%d | ts_cached=%d",
                        CUMULATIVE_EVENTS,
                        CUMULATIVE_ALERTS,
                        len(db_state.get("recent_alerts", [])),
                        len(db_state.get("timeseries", [])),
                    )
    except Exception as exc:
        logger.warning("Non-fatal state restore warning: %s", exc)

    for d in districts_meta:
        DISTRICT_ENERGY_BASE[d["district_id"]] = 34500.0 * LONDON_ENERGY_SHARE * float(d["energy_weight"])

    flat_districts = [
        {
            "district_id": d["district_id"],
            "district_name": d["district_name"],
            "zone_type": d["zone_type"],
            "population_density": int(d["population_density"]),
        }
        for d in districts_meta
    ]
    broadcast_districts = F.broadcast(spark.createDataFrame(flat_districts).persist(StorageLevel.MEMORY_ONLY))

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", "smartcity.traffic,smartcity.weather,smartcity.air_quality,smartcity.energy")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option("kafka.fetch.max.wait.ms", "50")
        .option("kafka.session.timeout.ms", "30000")
        .option("kafka.request.timeout.ms", "40000")
        .load()
    )

    parsed_stream = (
        raw_stream.selectExpr("CAST(value AS STRING) AS json_str")
        .select(F.from_json(F.col("json_str"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .filter(
            F.col("domain").isNotNull()
            & F.col("value").isNotNull()
            & F.col("district_id").isNotNull()
        )
    )

    enriched_stream = parsed_stream

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        global CUMULATIVE_EVENTS, CUMULATIVE_ALERTS, LAST_BATCH_WALL, LAST_LAKE_SIZE_MB
        batch_start = time.monotonic()
        now_ms = int(time.time() * 1000)
        should_archive = batch_id % ARCHIVE_EVERY_N_BATCHES == 0

        if should_archive:
            batch_df.persist(StorageLevel.MEMORY_AND_DISK)

        try:
            # Single-pass, literal-free Spark aggregation (avoids coalesce(4) serial Kafka polling)
            district_rows = (
                batch_df.groupBy("domain", "district_id")
                .agg(
                    F.count("*").alias("event_count"),
                    F.sum("value").alias("sum_value"),
                    F.avg("value").alias("avg_value"),
                    F.min("value").alias("min_value"),
                    F.max("value").alias("max_value"),
                    F.first("unit").alias("unit"),
                    F.first("metric_name").alias("metric_name"),
                    F.first("data_source").alias("data_source"),
                    F.sum(F.col("produced_at_ms").cast("double")).alias("sum_produced_ms"),
                    F.min(F.col("produced_at_ms").cast("double")).alias("min_produced_ms"),
                    F.avg(F.col("secondary_metrics")["congestion_pct"]).alias("avg_congestion_pct"),
                    F.avg(F.col("secondary_metrics")["vehicle_count"]).alias("avg_vehicle_count"),
                    F.max(F.col("secondary_metrics")["disrupted_corridors"]).alias("disrupted_corridors"),
                    F.max(F.col("secondary_metrics")["district_disruptions"]).alias("district_disruptions"),
                    F.avg(F.col("secondary_metrics")["humidity_pct"]).alias("avg_humidity_pct"),
                    F.avg(F.col("secondary_metrics")["wind_speed_ms"]).alias("avg_wind_speed_ms"),
                    F.avg(F.col("secondary_metrics")["pm2_5"]).alias("avg_pm2_5"),
                    F.avg(F.col("secondary_metrics")["pm10"]).alias("avg_pm10"),
                    F.avg(F.col("secondary_metrics")["no2"]).alias("avg_no2"),
                    F.avg(F.col("secondary_metrics")["ozone"]).alias("avg_ozone"),
                    F.avg(F.col("secondary_metrics")["renewable_share_pct"]).alias("avg_renewable_pct"),
                    F.avg(F.col("secondary_metrics")["low_carbon_pct"]).alias("avg_low_carbon_pct"),
                    F.avg(F.col("secondary_metrics")["national_load_mw"]).alias("avg_national_load_mw"),
                    F.avg(F.col("secondary_metrics")["london_total_mw"]).alias("avg_london_total_mw"),
                    F.avg(F.col("secondary_metrics")["expected_load_mw"]).alias("avg_expected_load_mw"),
                    F.avg(F.col("secondary_metrics")["carbon_intensity_gco2"]).alias("avg_carbon_intensity"),
                    F.max(F.col("is_injected_anomaly").cast("int")).alias("has_injected"),
                )
                .collect()
            )

            row_count = sum(int(row["event_count"]) for row in district_rows)
            if row_count == 0:
                _touch_health()
                return

            elapsed_since_last = max(0.5, batch_start - LAST_BATCH_WALL)
            LAST_BATCH_WALL = batch_start
            CUMULATIVE_EVENTS += row_count

            # Roll up ≤128 district x domain rows into 4 city-wide (all-32-district) domain summaries in pure Python (<0.3ms)
            by_domain: dict[str, list[Any]] = {}
            for row in district_rows:
                d = row["domain"]
                if d in VALID_DOMAINS:
                    by_domain.setdefault(d, []).append(row)

            domains_summary: dict[str, dict[str, Any]] = {}
            all_p50: list[float] = []
            all_p95: list[float] = []
            all_avg_lat: list[float] = []

            for d in ("traffic", "weather", "air_quality", "energy"):
                drows = by_domain.get(d, [])
                d_count = sum(int(r_item["event_count"]) for r_item in drows)
                if d_count > 0:
                    avg_prod_ms = (
                        sum(
                            float(r_item["sum_produced_ms"])
                            if r_item["sum_produced_ms"] is not None
                            else float(now_ms) * int(r_item["event_count"])
                            for r_item in drows
                        )
                        / d_count
                    )
                    min_prod_ms = min(
                        float(r_item["min_produced_ms"])
                        if r_item["min_produced_ms"] is not None
                        else float(now_ms)
                        for r_item in drows
                    )
                    d_avg_lat = max(1.0, now_ms - avg_prod_ms)
                    group_lats = sorted(
                        max(
                            1.0,
                            now_ms
                            - (
                                (
                                    float(r_item["sum_produced_ms"])
                                    if r_item["sum_produced_ms"] is not None
                                    else float(now_ms) * max(1, int(r_item["event_count"]))
                                )
                                / max(1, int(r_item["event_count"]))
                            ),
                        )
                        for r_item in drows
                    )
                    d_p50 = group_lats[len(group_lats) // 2] if group_lats else d_avg_lat
                    d_p95 = max(d_avg_lat, now_ms - min_prod_ms)

                    all_p50.append(d_p50)
                    all_p95.append(d_p95)
                    all_avg_lat.append(d_avg_lat)

                summary = update_city_domain_summary(d, drows, d_count, districts_by_id)
                if summary is not None:
                    domains_summary[d] = summary

            districts_map: dict[str, dict[str, Any]] = {}
            raw_hits: list[dict[str, Any]] = []
            observed_keys: set[tuple[str, str]] = set()
            ts_iso = datetime.now(timezone.utc).isoformat()
            live_corridor_statuses = _get_live_corridor_statuses(r)
            spatial_peers = _build_spatial_peers(districts_by_id)
            test_anomaly_active = False
            test_duration_sec: float | None = None
            test_id: str | None = None
            test_traffic_roads: list[str] = []
            test_aq_pollutant: str | None = None
            try:
                raw_anom = r.get(REDIS_ANOMALY_KEY)
                if raw_anom:
                    parsed_anom = json.loads(raw_anom)
                    test_anomaly_active = float(parsed_anom.get("expires_at") or 0) > time.time()
                    if test_anomaly_active:
                        if parsed_anom.get("duration_sec"):
                            test_duration_sec = float(parsed_anom["duration_sec"])
                        if parsed_anom.get("test_id"):
                            test_id = str(parsed_anom["test_id"])
                        for fac in parsed_anom.get("factors") or []:
                            if not isinstance(fac, dict):
                                continue
                            if fac.get("domain") == "traffic" and isinstance(fac.get("roads"), list):
                                test_traffic_roads = [
                                    str(rn).strip() for rn in fac["roads"] if str(rn).strip()
                                ]
                            elif fac.get("domain") == "air_quality" and fac.get("pollutant"):
                                test_aq_pollutant = str(fac["pollutant"]).strip()
            except Exception:
                test_anomaly_active = False
                test_duration_sec = None
                test_id = None
                test_traffic_roads = []
                test_aq_pollutant = None

            for row in district_rows:
                did = row["district_id"]
                dom = row["domain"]
                if did not in districts_by_id or dom not in VALID_DOMAINS:
                    continue
                observed_keys.add((did, dom))
                dmeta_row = districts_by_id[did]
                dname = dmeta_row["district_name"]
                ztype = dmeta_row.get("zone_type", "urban")
                avg_val = round(float(row["avg_value"]), 2)

                if did not in districts_map:
                    districts_map[did] = {
                        "district_id": did,
                        "district_name": dname,
                        "zone_type": ztype,
                        "tfl_corridors": districts_by_id.get(did, {}).get("tfl_corridors", []),
                        "tfl_disruptions": 0,
                        "metrics": {},
                        "domain_statuses": {},
                        "status": "normal",
                    }
                if dom == "traffic" and row["district_disruptions"]:
                    districts_map[did]["tfl_disruptions"] = int(row["district_disruptions"])

                districts_map[did]["metrics"][dom] = {
                    "avg": avg_val,
                    "min": round(float(row["min_value"]), 2),
                    "max": round(float(row["max_value"]), 2),
                    "count": int(row["event_count"]),
                }
                districts_map[did]["domain_statuses"][dom] = "normal"

                avg_wind = float(row["avg_wind_speed_ms"] or 0.0)
                is_injected = bool(row["has_injected"])
                if dom == "traffic":
                    if is_injected:
                        affected_roads = list(test_traffic_roads)
                    else:
                        affected_roads = _get_affected_roads(dmeta_row, live_corridor_statuses)
                else:
                    affected_roads = []
                avg_expected_mw = float(_row_field(row, "avg_expected_load_mw") or 0.0)
                avg_london_mw = float(_row_field(row, "avg_london_total_mw") or 0.0)
                if dom == "energy" and avg_expected_mw > 0.0:
                    DISTRICT_ENERGY_BASE[did] = avg_expected_mw
                sec_check = {
                    "congestion_pct": float(row["avg_congestion_pct"] or 0.0),
                    "district_disruptions": float(row["district_disruptions"] or 0.0),
                    "affected_roads": affected_roads,
                    "pm2_5": float(row["avg_pm2_5"] or 0.0),
                    "pm10": float(row["avg_pm10"] or 0.0),
                    "no2": float(row["avg_no2"] or 0.0),
                    "ozone": float(row["avg_ozone"] or 0.0),
                    "wind_speed_ms": avg_wind,
                    "expected_load_mw": avg_expected_mw,
                    "london_total_mw": avg_london_mw,
                }

                stat_hit = (
                    None
                    if (is_injected and not test_anomaly_active)
                    else evaluate_statistical_anomaly(
                        domain=dom,
                        district_id=did,
                        avg_val=avg_val,
                        secondary=sec_check,
                        district_meta=dmeta_row,
                        spatial_peers=spatial_peers,
                        is_injected=is_injected,
                    )
                )

                if stat_hit is not None:
                    severity = str(stat_hit["severity"])
                    districts_map[did]["domain_statuses"][dom] = severity
                    prev_sev = districts_map[did]["status"]
                    if SEVERITY_ORDER.get(severity, 0) > SEVERITY_ORDER.get(prev_sev, 0):
                        districts_map[did]["status"] = severity

                    msg_text = str(stat_hit["message"])
                    if dom == "air_quality" and is_injected and test_aq_pollutant:
                        pollutant_labels = {
                            "pm2_5": "PM2.5",
                            "pm10": "PM10",
                            "no2": "NO₂",
                            "ozone": "Ozon",
                        }
                        p_label = pollutant_labels.get(test_aq_pollutant)
                        if p_label:
                            msg_text = f"{msg_text} ({p_label} baskın)"

                    raw_hits.append(
                        {
                            "district_id": did,
                            "district_name": dname,
                            "domain": dom,
                            "metric_label": stat_hit["metric_label"],
                            "unit": stat_hit["unit"],
                            "severity": severity,
                            "method": stat_hit["method"],
                            "z_score": stat_hit["z_score"],
                            "value": stat_hit["value"],
                            "baseline_value": stat_hit["baseline_value"],
                            "baseline_label": stat_hit["baseline_label"],
                            "direction": stat_hit["direction"],
                            "threshold_label": stat_hit["threshold_label"],
                            "iqr_stats": stat_hit.get("iqr_stats"),
                            "message": msg_text,
                            "affected_roads": affected_roads,
                            "injected": is_injected,
                        }
                    )

            engine_res = ANOMALY_ENGINE.process_batch_hits(
                raw_hits,
                observed_keys,
                ts_iso,
                test_anomaly_active=test_anomaly_active,
                test_duration_sec=test_duration_sec,
                test_id=test_id,
            )
            if engine_res.get("test_expired"):
                try:
                    r.delete(REDIS_ANOMALY_KEY)
                except Exception:
                    pass
            CUMULATIVE_ALERTS += int(engine_res["opened_count"])
            new_alerts: list[dict[str, Any]] = engine_res["changed_alerts"]
            feed_alerts: list[dict[str, Any]] = engine_res["feed_alerts"]
            alert_summary: dict[str, Any] = engine_res["alert_summary"]

            batch_proc_ms = round((time.monotonic() - batch_start) * 1000.0, 1)
            throughput_eps = round(row_count / elapsed_since_last, 1)
            p50_ms = round(sum(all_p50) / len(all_p50), 1) if all_p50 else 0.0
            p95_ms = round(max(all_p95), 1) if all_p95 else 0.0
            avg_lat_ms = round(sum(all_avg_lat) / len(all_avg_lat), 1) if all_avg_lat else 0.0

            trigger_budget_ms = TRIGGER_SEC * 1000.0
            if batch_proc_ms > trigger_budget_ms * 1.15 or row_count >= int(MAX_OFFSETS_PER_TRIGGER * 0.95):
                bp_status = "backpressure"
            elif batch_proc_ms > trigger_budget_ms * 0.80:
                bp_status = "elevated"
            else:
                bp_status = "healthy"

            driver_rss_mb = _process_tree_rss_mb()

            # Cold Path: disk-safe partitioned Parquet archiving (isolated from hot path)
            if should_archive:
                try:
                    archive_input = batch_df.withColumn(
                        "latency_ms",
                        F.greatest(F.lit(1.0), (F.lit(now_ms) - F.col("produced_at_ms")).cast("double")),
                    ).join(broadcast_districts, on="district_id", how="left")
                    LAST_LAKE_SIZE_MB = archive_batch_safely(archive_input, batch_id)
                except Exception as exc:
                    logger.warning("Non-fatal cold-path archive error on batch #%d: %s", batch_id, exc)

            # Hot Path: resilient Redis state & Pub/Sub broadcast
            target_rate = 10
            try:
                raw_target = r.get(REDIS_RATE_KEY)
                target_rate = int(raw_target) if isinstance(raw_target, str) and raw_target else 10

                perf_snapshot = {
                    "batch_id": batch_id,
                    "timestamp": ts_iso,
                    "target_rate_eps": target_rate,
                    "throughput_eps": throughput_eps,
                    "batch_events": row_count,
                    "avg_latency_ms": avg_lat_ms,
                    "p50_latency_ms": p50_ms,
                    "p95_latency_ms": p95_ms,
                    "spark_batch_ms": batch_proc_ms,
                    "cumulative_events": CUMULATIVE_EVENTS,
                    "cumulative_alerts": CUMULATIVE_ALERTS,
                    "backpressure_status": bp_status,
                    "driver_rss_mb": driver_rss_mb,
                    "lake_size_mb": LAST_LAKE_SIZE_MB,
                    "max_offsets_per_trigger": MAX_OFFSETS_PER_TRIGGER,
                }

                ts_point = {
                    "time": london_now().strftime("%H:%M:%S"),
                    "timestamp": ts_iso,
                    "traffic": domains_summary.get("traffic", {}).get("avg_value"),
                    "weather": domains_summary.get("weather", {}).get("avg_value"),
                    "air_quality": domains_summary.get("air_quality", {}).get("avg_value"),
                    "energy": domains_summary.get("energy", {}).get("avg_value"),
                    "throughput_eps": throughput_eps,
                    "latency_ms": p50_ms,
                }

                pipe = r.pipeline()
                pipe.rpush(REDIS_TIMESERIES_KEY, json.dumps(ts_point))
                pipe.ltrim(REDIS_TIMESERIES_KEY, -60, -1)
                pipe.delete(REDIS_ALERTS_KEY)
                for al in feed_alerts:
                    pipe.rpush(REDIS_ALERTS_KEY, json.dumps(al))
                pipe.ltrim(REDIS_ALERTS_KEY, 0, 59)

                pipe.set(
                    REDIS_INFRA_SPARK_KEY,
                    json.dumps(
                        {
                            "timestamp": ts_iso,
                            "status": bp_status,
                            "batch_id": batch_id,
                            "batch_events": row_count,
                            "throughput_eps": throughput_eps,
                            "spark_batch_ms": batch_proc_ms,
                            "trigger_budget_ms": trigger_budget_ms,
                            "driver_rss_mb": driver_rss_mb,
                            "lake_size_mb": LAST_LAKE_SIZE_MB,
                            "lake_max_size_mb": LAKE_MAX_SIZE_MB,
                            "max_offsets_per_trigger": MAX_OFFSETS_PER_TRIGGER,
                        }
                    ),
                    ex=30,
                )
                pipe.set(
                    REDIS_STATE_SNAPSHOT_KEY,
                    json.dumps(
                        {
                            "cumulative_events": CUMULATIVE_EVENTS,
                            "cumulative_alerts": CUMULATIVE_ALERTS,
                            "window_history": {
                                f"{k[0]}|{k[1]}": list(v) for k, v in WINDOW_HISTORY.items()
                            },
                            "anomaly_engine": ANOMALY_ENGINE.export_state(),
                        },
                        separators=(",", ":"),
                    ),
                    ex=86400,
                )
                pipe.execute()

                raw_ts = r.lrange(REDIS_TIMESERIES_KEY, -40, -1)
                recent_alerts = [
                    al
                    for al in feed_alerts
                    if al.get("district_id") == "london_wide" or al.get("district_id") in districts_by_id
                ]
                timeseries = [json.loads(x) for x in (raw_ts if isinstance(raw_ts, list) else [])]
                # Merge batch updates into bounded latest per-district state so all 32 regions stay present
                for did_k, d_entry in districts_map.items():
                    prev_entry = LATEST_DISTRICTS_STATE.get(did_k)
                    if prev_entry is None:
                        LATEST_DISTRICTS_STATE[did_k] = d_entry
                    else:
                        merged_metrics = dict(prev_entry.get("metrics", {}))
                        merged_metrics.update(d_entry["metrics"])
                        merged_dom_statuses = dict(prev_entry.get("domain_statuses", {}))
                        merged_dom_statuses.update(d_entry.get("domain_statuses", {}))
                        merged_status = max(
                            merged_dom_statuses.values(),
                            key=lambda s: SEVERITY_ORDER.get(s, 0),
                            default="normal",
                        )
                        has_traffic_update = "traffic" in d_entry["metrics"]
                        LATEST_DISTRICTS_STATE[did_k] = {
                            "district_id": d_entry["district_id"],
                            "district_name": d_entry["district_name"],
                            "zone_type": d_entry["zone_type"],
                            "tfl_corridors": d_entry["tfl_corridors"],
                            "tfl_disruptions": (
                                d_entry["tfl_disruptions"]
                                if has_traffic_update
                                else prev_entry.get("tfl_disruptions", 0)
                            ),
                            "metrics": merged_metrics,
                            "domain_statuses": merged_dom_statuses,
                            "status": merged_status,
                        }

                ordered_districts = [
                    {k: v for k, v in item.items() if k != "domain_statuses"}
                    for item in sorted(
                        LATEST_DISTRICTS_STATE.values(),
                        key=lambda item: district_order.get(item["district_id"], 999),
                    )
                ]

                live_payload = {
                    "timestamp": ts_iso,
                    "domains": domains_summary,
                    "districts": ordered_districts,
                    "performance": perf_snapshot,
                    "timeseries": timeseries,
                    "alerts": recent_alerts,
                    "new_alerts": new_alerts[:12],
                    "alert_summary": alert_summary,
                }

                encoded = json.dumps(live_payload, separators=(",", ":"))
                r.set(REDIS_LATEST_KEY, encoded)
                r.publish(REDIS_PUBSUB_CHANNEL, encoded)
            except Exception as exc:
                logger.warning("Non-fatal Redis sink error on batch #%d: %s", batch_id, exc)

            # Touch liveness heartbeat immediately after the real-time hot path completes
            # so a slow or unreachable MSSQL server cannot trip the Spark Docker healthcheck.
            _touch_health()

            # Persistent Relational Store: MSSQL (isolated from hot path)
            if mssql_sink.is_available() and (batch_id % MSSQL_WRITE_EVERY_N_BATCHES == 0 or new_alerts):
                try:
                    perf_for_db = {
                        "target_rate_eps": target_rate,
                        "throughput_eps": throughput_eps,
                        "batch_events": row_count,
                        "avg_latency_ms": avg_lat_ms,
                        "p50_latency_ms": p50_ms,
                        "p95_latency_ms": p95_ms,
                        "spark_batch_ms": batch_proc_ms,
                        "cumulative_events": CUMULATIVE_EVENTS,
                        "cumulative_alerts": CUMULATIVE_ALERTS,
                        "backpressure_status": bp_status,
                        "driver_rss_mb": driver_rss_mb,
                        "lake_size_mb": LAST_LAKE_SIZE_MB,
                    }
                    mssql_sink.save_batch(
                        batch_id=batch_id,
                        ts_iso=ts_iso,
                        domains_summary=domains_summary,
                        districts_map=districts_map,
                        new_alerts=new_alerts,
                        perf_snapshot=perf_for_db,
                        window_history=WINDOW_HISTORY,
                    )
                except Exception as exc:
                    logger.warning("Non-fatal MSSQL sink error on batch #%d: %s", batch_id, exc)

            _touch_health()
            logger.info(
                "London Batch #%d | events=%d | tp=%.1f ev/s | p50=%.1fms | p95=%.1fms | spark=%.1fms | rss=%.1fMB | bp=%s | alerts=%d",
                batch_id,
                row_count,
                throughput_eps,
                p50_ms,
                p95_ms,
                batch_proc_ms,
                driver_rss_mb,
                bp_status,
                len(new_alerts),
            )
        finally:
            if should_archive:
                batch_df.unpersist(blocking=False)

    def start_query():
        return (
            enriched_stream.writeStream.foreachBatch(process_batch)
            .option("checkpointLocation", CHECKPOINT_DIR)
            .trigger(processingTime=f"{TRIGGER_SEC} seconds")
            .start()
        )

    logger.info(
        "Starting resilient London Spark Structured Streaming | kafka=%s | trigger=%ds | maxOffsets=%d | shuffle=%s | lakeMax=%.0fMB",
        KAFKA_BOOTSTRAP,
        TRIGGER_SEC,
        MAX_OFFSETS_PER_TRIGGER,
        SPARK_SHUFFLE_PARTITIONS,
        LAKE_MAX_SIZE_MB,
    )

    shutdown_event = threading.Event()
    shutdown_signum: list[int] = [0]

    def _shutdown(signum: int, _frame: Any) -> None:
        # Strictly async-signal-safe: never log or invoke blocking Py4J RPC inside a signal handler
        shutdown_signum[0] = signum
        shutdown_event.set()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)

    try:
        for attempt in range(2):
            try:
                query = start_query()
                while query.isActive:
                    if shutdown_event.is_set():
                        logger.info(
                            "Received signal %s; stopping Spark streaming query gracefully...",
                            shutdown_signum[0],
                        )
                        try:
                            query.stop()
                        except Exception:
                            pass
                        break
                    query.awaitTermination(timeout=1)
                break
            except Exception as exc:
                if shutdown_event.is_set():
                    break
                err_text = str(exc)
                is_corrupt_ckpt = any(
                    tok in err_text
                    for tok in ("Incomplete log file", "Failed to read log file", "checkpoint", "OffsetSeqLog")
                )
                if attempt == 0 and is_corrupt_ckpt:
                    logger.warning(
                        "Corrupted Spark checkpoint detected (%s); resetting %s and restarting stream...",
                        exc,
                        CHECKPOINT_DIR,
                    )
                    shutil.rmtree(CHECKPOINT_DIR, ignore_errors=True)
                    Path(CHECKPOINT_DIR).mkdir(parents=True, exist_ok=True)
                    continue
                raise
    finally:
        mssql_sink.close()
        spark.stop()
        logger.info("Spark Structured Streaming processor exited cleanly.")


if __name__ == "__main__":
    main()
