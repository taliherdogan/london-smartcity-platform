"""Historical Open API Backfill Service for MSSQL (SmartCityDB).

Fills missing past hours in MSSQL using a strict, idempotent priority hierarchy:
  1. Live Spark Streaming records (`batch_id >= 0`) — NEVER overwritten.
  2. Official Historical Open APIs (`batch_id = -1`): Open-Meteo Weather, Open-Meteo AQI,
     Elexon BMRS, and NESO Region 13.
     By default (`MSSQL_BACKFILL_ALLOW_TRAFFIC_MODEL=false`), synthetic/model traffic is
     NOT inserted into MSSQL so all stored traffic records remain 100% real.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx

try:
    import pymssql
except ImportError:  # pragma: no cover - optional in slim unit-test environments
    pymssql = None  # type: ignore[assignment]

from energy_model import compute_district_loads_mw
from history_service import (
    DEFAULT_LONDON_FREE_FLOW_KMH,
    LONDON_ENERGY_SHARE,
    LONDON_LAT,
    LONDON_LON,
    _fetch_elexon_demand,
    _fetch_neso_london_carbon,
    _fetch_open_meteo_air_quality,
    _fetch_open_meteo_weather,
    _model_historical_traffic,
    _uk_utc_offset,
    build_expected_hour_keys,
    load_districts_metadata,
    london_now,
    resolve_date_range,
)
from mssql_reader import _config as mssql_config

logger = logging.getLogger("backfill_service")

BATCH_ID_API_BACKFILL = -1
VALID_DOMAINS = ("traffic", "weather", "air_quality", "energy")
INSERT_CHUNK_SIZE = 500

_SYNC_LOCK = asyncio.Lock()
_BACKFILL_STATUS: dict[str, Any] = {
    "running": False,
    "last_run_at": None,
    "last_trigger": None,
    "last_result": None,
    "last_error": None,
}


def backfill_settings() -> dict[str, Any]:
    return {
        "auto_enabled": os.getenv("MSSQL_AUTO_BACKFILL_ENABLED", "true").lower() in ("1", "true", "yes"),
        "auto_hours": max(1, min(168, int(os.getenv("MSSQL_AUTO_BACKFILL_HOURS", "72")))),
        "allow_traffic_model": os.getenv("MSSQL_BACKFILL_ALLOW_TRAFFIC_MODEL", "false").lower() in ("1", "true", "yes"),
    }


def get_backfill_status() -> dict[str, Any]:
    cfg = backfill_settings()
    return {
        "running": _BACKFILL_STATUS["running"],
        "auto_enabled": cfg["auto_enabled"],
        "auto_hours": cfg["auto_hours"],
        "allow_traffic_model": cfg["allow_traffic_model"],
        "last_run_at": _BACKFILL_STATUS["last_run_at"],
        "last_trigger": _BACKFILL_STATUS["last_trigger"],
        "last_result": _BACKFILL_STATUS["last_result"],
        "last_error": _BACKFILL_STATUS["last_error"],
    }


def _median(values: list[float]) -> float:
    s = sorted(values)
    n = len(s)
    mid = n // 2
    if n % 2 == 1:
        return s[mid]
    return 0.5 * (s[mid - 1] + s[mid])


def _statistical_status(value: float, series: list[float], *, min_floor: float = 0.5) -> str:
    """Classify a historical observation via Robust MAD Z-Score (non-rule-based)."""
    if len(series) < 6:
        return "normal"
    med = _median(series)
    mad = _median([abs(x - med) for x in series])
    mean = sum(series) / len(series)
    std = math.sqrt(sum((x - mean) ** 2 for x in series) / len(series))
    floor = max(abs(med) * 0.04, min_floor)
    sigma = max(1.4826 * mad, std * 0.5, floor)
    z = abs(value - med) / sigma
    if z >= 4.2:
        return "critical"
    if z >= 3.0:
        return "warning"
    return "normal"


def _london_naive_to_utc_naive(lon_naive: datetime) -> datetime:
    """Convert a Europe/London naive datetime into a UTC naive datetime (GMT/BST aware)."""
    assumed_utc = lon_naive.replace(tzinfo=timezone.utc)
    offset = _uk_utc_offset(assumed_utc)
    candidate_utc = assumed_utc - offset
    verified_offset = _uk_utc_offset(candidate_utc)
    return (assumed_utc - verified_offset).replace(tzinfo=None)


def _connect_rw(timeout: int = 15) -> Any:
    cfg = mssql_config()
    if not cfg["enabled"] or pymssql is None:
        raise RuntimeError("MSSQL is disabled or pymssql is unavailable")
    return pymssql.connect(
        server=cfg["host"],
        port=str(cfg["port"]),
        user=cfg["user"],
        password=cfg["password"],
        database=cfg["database"],
        login_timeout=timeout,
        timeout=timeout,
        autocommit=False,
        charset="UTF-8",
    )


def _check_schema_ready() -> bool:
    cfg = mssql_config()
    if not cfg["enabled"] or pymssql is None:
        return False
    conn = None
    try:
        conn = _connect_rw(timeout=5)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT CASE
                    WHEN OBJECT_ID(N'dbo.alan_ozetleri', N'U') IS NOT NULL
                     AND OBJECT_ID(N'dbo.bolge_olcumleri', N'U') IS NOT NULL
                     AND COL_LENGTH(N'dbo.alan_ozetleri', N'londra_zamani') IS NOT NULL
                     AND COL_LENGTH(N'dbo.bolge_olcumleri', N'bolge_id') IS NOT NULL
                    THEN 1 ELSE 0
                END
                """
            )
            row = cur.fetchone()
            return bool(row and row[0] == 1)
    except Exception:
        return False
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


async def wait_for_mssql_schema(max_wait_sec: float = 60.0) -> bool:
    deadline = asyncio.get_running_loop().time() + max_wait_sec
    while True:
        if await asyncio.to_thread(_check_schema_ready):
            return True
        if asyncio.get_running_loop().time() >= deadline:
            return False
        await asyncio.sleep(2.5)


def _inspect_existing_mssql_coverage(
    window_start_lon: datetime,
    window_end_lon: datetime,
) -> dict[str, Any]:
    """Query existing live and API backfill rows in MSSQL for idempotent sync."""
    live_hours: dict[str, set[str]] = defaultdict(set)
    api_hours: dict[str, set[str]] = defaultdict(set)
    district_hours: dict[str, set[str]] = defaultdict(set)

    conn = None
    try:
        conn = _connect_rw(timeout=10)
        with conn.cursor(as_dict=True) as cur:
            cur.execute(
                """
                SELECT
                    DATEADD(HOUR, DATEDIFF(HOUR, 0, londra_zamani), 0) AS hour_bucket,
                    alan AS domain,
                    COUNT(DISTINCT bolge_id) AS district_cnt
                FROM dbo.bolge_olcumleri
                WHERE londra_zamani >= %s AND londra_zamani <= %s
                GROUP BY DATEADD(HOUR, DATEDIFF(HOUR, 0, londra_zamani), 0), alan
                """,
                (window_start_lon, window_end_lon),
            )
            for row in cur.fetchall() or []:
                hb = row.get("hour_bucket")
                dom = str(row.get("domain") or "")
                cnt = int(row.get("district_cnt") or 0)
                if not isinstance(hb, datetime) or dom not in VALID_DOMAINS or cnt <= 0:
                    continue
                district_hours[hb.strftime("%Y-%m-%dT%H:00")].add(dom)

            cur.execute(
                """
                SELECT
                    DATEADD(HOUR, DATEDIFF(HOUR, 0, londra_zamani), 0) AS hour_bucket,
                    alan AS domain,
                    MAX(CASE WHEN batch_no >= 0 THEN 1 ELSE 0 END) AS has_live,
                    MAX(CASE WHEN batch_no = %s THEN 1 ELSE 0 END) AS has_api
                FROM dbo.alan_ozetleri
                WHERE londra_zamani >= %s AND londra_zamani <= %s
                GROUP BY DATEADD(HOUR, DATEDIFF(HOUR, 0, londra_zamani), 0), alan
                """,
                (BATCH_ID_API_BACKFILL, window_start_lon, window_end_lon),
            )
            for row in cur.fetchall() or []:
                hb = row.get("hour_bucket")
                dom = str(row.get("domain") or "")
                if not isinstance(hb, datetime) or dom not in VALID_DOMAINS:
                    continue
                h_key = hb.strftime("%Y-%m-%dT%H:00")
                if row.get("has_live"):
                    live_hours[h_key].add(dom)
                if row.get("has_api"):
                    api_hours[h_key].add(dom)

        return {
            "live_hours": live_hours,
            "api_hours": api_hours,
            "district_hours": district_hours,
        }
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _write_backfill_rows(
    *,
    domain_rows: list[tuple[Any, ...]],
    district_rows: list[tuple[Any, ...]],
) -> None:
    """Persist new API backfill rows atomically in chunked executemany batches."""
    if not domain_rows and not district_rows:
        return

    conn = None
    try:
        conn = _connect_rw(timeout=30)
        with conn.cursor() as cur:
            if domain_rows:
                sql_dom = """
                    INSERT INTO dbo.alan_ozetleri (
                        kayit_zamani_utc, londra_zamani, batch_no, alan, metrik_adi,
                        ortalama_deger, en_dusuk_deger, en_yuksek_deger, birim, olay_sayisi,
                        veri_kaynagi, ikincil_metrikler_json
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """
                for i in range(0, len(domain_rows), INSERT_CHUNK_SIZE):
                    cur.executemany(sql_dom, domain_rows[i : i + INSERT_CHUNK_SIZE])

            if district_rows:
                sql_dist = """
                    INSERT INTO dbo.bolge_olcumleri (
                        kayit_zamani_utc, londra_zamani, batch_no, bolge_id, bolge_adi,
                        bolge_tipi, alan, ortalama_deger, en_dusuk_deger, en_yuksek_deger,
                        olay_sayisi, durum, tfl_yol_aksamasi
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """
                for i in range(0, len(district_rows), INSERT_CHUNK_SIZE):
                    cur.executemany(sql_dist, district_rows[i : i + INSERT_CHUNK_SIZE])

        conn.commit()
    except Exception:
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        raise
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


async def _build_api_backfill_rows(
    *,
    start_date: date,
    end_date: date,
    window_start_lon: datetime,
    window_end_lon: datetime,
    now_lon: datetime,
    districts: list[dict[str, Any]],
    coverage: dict[str, Any],
    include_districts: bool,
    allow_traffic_model: bool,
    http_client: httpx.AsyncClient | None = None,
) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]], dict[str, Any]]:
    """Fill remaining missing completed hours using official historical Open APIs."""
    live_hours: dict[str, set[str]] = coverage["live_hours"]
    api_hours: dict[str, set[str]] = coverage["api_hours"]
    district_hours: dict[str, set[str]] | None = coverage.get("district_hours")

    current_hour_floor = now_lon.replace(minute=0, second=0, microsecond=0, tzinfo=None)
    all_hour_keys = build_expected_hour_keys(start_date, end_date, now_lon)
    target_domains = VALID_DOMAINS if allow_traffic_model else ("weather", "air_quality", "energy")

    missing_dom_by_hour: dict[str, set[str]] = {}
    missing_dist_by_hour: dict[str, set[str]] = {}
    missing_by_hour: dict[str, set[str]] = {}
    for h_key in all_hour_keys:
        h_dt = datetime.strptime(h_key, "%Y-%m-%dT%H:%M")
        if h_dt < window_start_lon.replace(minute=0, second=0, microsecond=0):
            continue
        if h_dt > window_end_lon:
            continue
        # Only backfill fully completed past hours so we never collide with the active live hour
        if h_dt >= current_hour_floor:
            continue

        covered = live_hours.get(h_key, set()) | api_hours.get(h_key, set())
        needed_dom = {d for d in target_domains if d not in covered}
        if include_districts and district_hours is not None:
            dist_covered = district_hours.get(h_key, set())
            needed_dist = {d for d in target_domains if d not in dist_covered}
        else:
            needed_dist = set(needed_dom) if include_districts else set()

        combined = needed_dom | needed_dist
        if combined:
            missing_dom_by_hour[h_key] = needed_dom
            missing_dist_by_hour[h_key] = needed_dist
            missing_by_hour[h_key] = combined

    if not missing_by_hour:
        return [], [], {"api_hours_filled": 0, "api_sources_used": []}

    today_lon = now_lon.date()
    need_weather = any(("weather" in s or "traffic" in s) for s in missing_by_hour.values())
    need_aqi = any("air_quality" in s for s in missing_by_hour.values())
    need_energy = any("energy" in s for s in missing_by_hour.values())

    async def _run_fetches(client: httpx.AsyncClient):
        tasks: dict[str, Any] = {}
        if need_weather:
            tasks["weather"] = _fetch_open_meteo_weather(client, LONDON_LAT, LONDON_LON, start_date, end_date, today_lon)
        if need_aqi:
            tasks["aqi"] = _fetch_open_meteo_air_quality(client, LONDON_LAT, LONDON_LON, start_date, end_date)
        if need_energy:
            tasks["elexon"] = _fetch_elexon_demand(client, start_date, end_date)
            tasks["neso"] = _fetch_neso_london_carbon(client, start_date, end_date)
        keys = list(tasks.keys())
        results = await asyncio.gather(*(tasks[k] for k in keys))
        return dict(zip(keys, results))

    if http_client is not None:
        fetched = await _run_fetches(http_client)
    else:
        async with httpx.AsyncClient(timeout=15.0, follow_redirects=True) as client:
            fetched = await _run_fetches(client)

    weather_api, weather_ok = fetched.get("weather", ({}, False))
    aqi_api, aqi_ok = fetched.get("aqi", ({}, False))
    elexon_api, elexon_ok = fetched.get("elexon", ({}, False))
    neso_api, neso_ok = fetched.get("neso", ({}, False))

    domain_rows: list[tuple[Any, ...]] = []
    district_rows: list[tuple[Any, ...]] = []
    filled_hours: set[str] = set()
    sources_used: set[str] = set()

    n_dist = max(len(districts), 1)
    weather_temp_series = [
        float(pt["weather"]) for pt in weather_api.values() if pt.get("weather") is not None
    ]
    weather_wind_series = [
        float(pt["wind_speed_ms"]) for pt in weather_api.values() if pt.get("wind_speed_ms") is not None
    ]
    aqi_series = [
        float(pt["air_quality"]) for pt in aqi_api.values() if pt.get("air_quality") is not None
    ]

    for h_key in sorted(missing_by_hour.keys()):
        needed = missing_by_hour[h_key]
        needed_dom = missing_dom_by_hour.get(h_key, set())
        needed_dist = missing_dist_by_hour.get(h_key, set())
        h_dt = datetime.strptime(h_key, "%Y-%m-%dT%H:%M")
        rec_utc = _london_naive_to_utc_naive(h_dt)

        w_pt = weather_api.get(h_key)
        aq_pt = aqi_api.get(h_key)
        nat_mw = elexon_api.get(h_key)
        neso_pt = neso_api.get(h_key)

        # Weather (real Open-Meteo only)
        if "weather" in needed and w_pt is not None:
            base_temp = float(w_pt["weather"])
            hum = float(w_pt.get("humidity_pct", 76.0))
            wind = float(w_pt.get("wind_speed_ms", 4.0))
            precip = float(w_pt.get("precipitation_mm", 0.0))

            dist_temps = [round(base_temp + float(d.get("temp_offset_c", 0.0)), 2) for d in districts] or [base_temp]
            if "weather" in needed_dom:
                domain_rows.append(
                    (
                        rec_utc,
                        h_dt,
                        BATCH_ID_API_BACKFILL,
                        "weather",
                        "temperature_c",
                        round(sum(dist_temps) / len(dist_temps), 2),
                        round(min(dist_temps), 2),
                        round(max(dist_temps), 2),
                        "°C",
                        1,
                        "Open-Meteo Historical Backfill",
                        json.dumps(
                            {
                                "humidity_pct": round(hum, 1),
                                "wind_speed_ms": round(wind, 2),
                                "precipitation_mm": round(precip, 2),
                            },
                            separators=(",", ":"),
                        ),
                    )
                )
            if include_districts and "weather" in needed_dist:
                temp_st = _statistical_status(base_temp, weather_temp_series, min_floor=0.6)
                wind_st = _statistical_status(wind, weather_wind_series, min_floor=0.8)
                w_status = (
                    "critical"
                    if ("critical" in (temp_st, wind_st))
                    else ("warning" if ("warning" in (temp_st, wind_st)) else "normal")
                )
                for d, t_val in zip(districts, dist_temps):
                    district_rows.append(
                        (
                            rec_utc,
                            h_dt,
                            BATCH_ID_API_BACKFILL,
                            str(d["district_id"]),
                            str(d["district_name"]),
                            str(d.get("zone_type") or "urban"),
                            "weather",
                            t_val,
                            t_val,
                            t_val,
                            1,
                            w_status,
                            0,
                        )
                    )
            filled_hours.add(h_key)
            sources_used.add("Open-Meteo Weather")

        # Air Quality (real Open-Meteo AQI only — 4 criteria: PM2.5, PM10, NO2, O3)
        if "air_quality" in needed and aq_pt is not None:
            base_aqi = float(aq_pt["air_quality"])
            pm25 = float(aq_pt.get("pm2_5", 6.0))
            pm10 = float(aq_pt.get("pm10", 11.0))
            no2 = float(aq_pt.get("no2", 16.0))
            ozone = float(aq_pt.get("ozone", 42.0))

            dist_aqis = [round(max(4.0, base_aqi * float(d.get("aqi_factor", 1.0))), 1) for d in districts] or [base_aqi]
            if "air_quality" in needed_dom:
                domain_rows.append(
                    (
                        rec_utc,
                        h_dt,
                        BATCH_ID_API_BACKFILL,
                        "air_quality",
                        "us_aqi",
                        round(sum(dist_aqis) / len(dist_aqis), 2),
                        round(min(dist_aqis), 2),
                        round(max(dist_aqis), 2),
                        "AQI",
                        1,
                        "Open-Meteo AQI Historical Backfill",
                        json.dumps(
                            {
                                "pm2_5": round(pm25, 2),
                                "pm10": round(pm10, 2),
                                "no2": round(no2, 2),
                                "ozone": round(ozone, 2),
                            },
                            separators=(",", ":"),
                        ),
                    )
                )
            if include_districts and "air_quality" in needed_dist:
                # Compare unscaled city baseline against city baseline series so high-aqi_factor boroughs are not falsely biased
                aq_status = _statistical_status(base_aqi, aqi_series, min_floor=2.5)
                for d, a_val in zip(districts, dist_aqis):
                    district_rows.append(
                        (
                            rec_utc,
                            h_dt,
                            BATCH_ID_API_BACKFILL,
                            str(d["district_id"]),
                            str(d["district_name"]),
                            str(d.get("zone_type") or "urban"),
                            "air_quality",
                            a_val,
                            a_val,
                            a_val,
                            1,
                            aq_status,
                            0,
                        )
                    )
            filled_hours.add(h_key)
            sources_used.add("Open-Meteo Air Quality")

        # Energy (real Elexon BMRS + NESO Region 13 + DESNZ sectoral & HDD/CDD allocation)
        if "energy" in needed and nat_mw is not None:
            london_total_mw = round(float(nat_mw) * LONDON_ENERGY_SHARE, 1)
            carbon = float((neso_pt or {}).get("carbon_intensity_gco2", 180.0))
            ren_pct = float((neso_pt or {}).get("renewable_share_pct", 34.0))
            temp_for_energy = float(w_pt["weather"]) if w_pt is not None and w_pt.get("weather") is not None else None

            if districts:
                loads_map = compute_district_loads_mw(
                    london_total_mw=london_total_mw,
                    districts=districts,
                    hour=h_dt.hour,
                    weekday=h_dt.weekday(),
                    default_temp_c=temp_for_energy,
                )
                dist_mws = [loads_map[str(d["district_id"])] for d in districts]
            else:
                dist_mws = [round(london_total_mw / 32.0, 2)]

            has_neso = neso_pt is not None
            en_source = "Elexon BMRS + NESO Historical Backfill" if has_neso else "Elexon BMRS Historical Backfill"
            if "energy" in needed_dom:
                domain_rows.append(
                    (
                        rec_utc,
                        h_dt,
                        BATCH_ID_API_BACKFILL,
                        "energy",
                        "district_load_mw",
                        round(sum(dist_mws) / len(dist_mws), 2),
                        round(min(dist_mws), 2),
                        round(max(dist_mws), 2),
                        "MW",
                        1,
                        en_source,
                        json.dumps(
                            {
                                "national_load_mw": round(float(nat_mw), 1),
                                "london_total_mw": london_total_mw,
                                "renewable_share_pct": round(ren_pct, 1),
                                "carbon_intensity_gco2": round(carbon, 1),
                            },
                            separators=(",", ":"),
                        ),
                    )
                )
            if include_districts and "energy" in needed_dist:
                for d, mw_val in zip(districts, dist_mws):
                    district_rows.append(
                        (
                            rec_utc,
                            h_dt,
                            BATCH_ID_API_BACKFILL,
                            str(d["district_id"]),
                            str(d["district_name"]),
                            str(d.get("zone_type") or "urban"),
                            "energy",
                            mw_val,
                            mw_val,
                            mw_val,
                            1,
                            "normal",
                            0,
                        )
                    )
            filled_hours.add(h_key)
            sources_used.add("Elexon BMRS + NESO" if neso_ok else "Elexon BMRS")

        # Traffic (optional model — disabled by default unless allow_traffic_model=True)
        if "traffic" in needed and allow_traffic_model:
            precip_mm = float((w_pt or {}).get("precipitation_mm", 0.0))
            wind_ms = float((w_pt or {}).get("wind_speed_ms", 4.0))
            dist_speeds: list[float] = []
            dist_congs: list[float] = []
            for d in districts:
                ff = float(d.get("free_flow_kmh", DEFAULT_LONDON_FREE_FLOW_KMH))
                sp, cg = _model_historical_traffic(h_dt, ff, str(d["district_id"]), precip_mm, wind_ms)
                dist_speeds.append(sp)
                dist_congs.append(cg)
            if not dist_speeds:
                sp, cg = _model_historical_traffic(h_dt, DEFAULT_LONDON_FREE_FLOW_KMH, "all", precip_mm, wind_ms)
                dist_speeds, dist_congs = [sp], [cg]

            if "traffic" in needed_dom:
                domain_rows.append(
                    (
                        rec_utc,
                        h_dt,
                        BATCH_ID_API_BACKFILL,
                        "traffic",
                        "avg_speed_kmh",
                        round(sum(dist_speeds) / len(dist_speeds), 2),
                        round(min(dist_speeds), 2),
                        round(max(dist_speeds), 2),
                        "km/h",
                        1,
                        "TfL Diurnal + Historical Weather (Backfill Model)",
                        json.dumps(
                            {"congestion_pct": round(sum(dist_congs) / len(dist_congs), 1)},
                            separators=(",", ":"),
                        ),
                    )
                )
            if include_districts and "traffic" in needed_dist:
                speed_ratios = [
                    sp / max(float(d.get("free_flow_kmh", DEFAULT_LONDON_FREE_FLOW_KMH)), 1.0)
                    for d, sp in zip(districts, dist_speeds)
                ]
                for d, sp, ratio in zip(districts, dist_speeds, speed_ratios):
                    tr_st = _statistical_status(ratio, speed_ratios, min_floor=0.05)
                    district_rows.append(
                        (
                            rec_utc,
                            h_dt,
                            BATCH_ID_API_BACKFILL,
                            str(d["district_id"]),
                            str(d["district_name"]),
                            str(d.get("zone_type") or "urban"),
                            "traffic",
                            sp,
                            sp,
                            sp,
                            1,
                            tr_st,
                            0,
                        )
                    )
            filled_hours.add(h_key)
            sources_used.add("TfL Diurnal Model")

    return (
        domain_rows,
        district_rows,
        {
            "api_hours_filled": len(filled_hours),
            "api_sources_used": sorted(sources_used),
            "weather_api_ok": weather_ok,
            "aqi_api_ok": aqi_ok,
            "elexon_api_ok": elexon_ok,
            "neso_api_ok": neso_ok,
        },
    )


async def sync_missing_to_mssql(
    *,
    metadata_path: str | Path,
    start_date: str | None = None,
    end_date: str | None = None,
    hours: int | None = None,
    source_mode: str = "auto",
    include_districts: bool = True,
    allow_traffic_model: bool | None = None,
    trigger: str = "manual",
    http_client: httpx.AsyncClient | None = None,
    now_london_override: datetime | None = None,
) -> dict[str, Any]:
    """Synchronize missing past hours from official historical Open APIs into MSSQL."""
    cfg = backfill_settings()
    eff_allow_traffic_model = (
        cfg["allow_traffic_model"] if allow_traffic_model is None else bool(allow_traffic_model)
    )
    if source_mode not in ("auto", "api_only"):
        raise ValueError("source_mode must be one of: auto, api_only")

    m_cfg = mssql_config()
    if not m_cfg["enabled"] or pymssql is None:
        return {
            "ok": False,
            "skipped": True,
            "reason": "MSSQL is disabled or pymssql unavailable",
        }

    now_lon = now_london_override or london_now()
    today_lon = now_lon.date()

    if start_date or end_date:
        s_date, e_date = resolve_date_range(start_date=start_date, end_date=end_date, today=today_lon)
        window_start_lon = datetime(s_date.year, s_date.month, s_date.day, 0, 0, 0)
        window_end_lon = (
            now_lon.replace(tzinfo=None, microsecond=0)
            if e_date >= today_lon
            else datetime(e_date.year, e_date.month, e_date.day, 23, 59, 59)
        )
    else:
        lookback_h = max(1, min(744, int(hours if hours is not None else cfg["auto_hours"])))
        window_end_lon = now_lon.replace(tzinfo=None, microsecond=0)
        window_start_lon = (window_end_lon - timedelta(hours=lookback_h)).replace(minute=0, second=0, microsecond=0)
        s_date = window_start_lon.date()
        e_date = window_end_lon.date()

    async with _SYNC_LOCK:
        _BACKFILL_STATUS["running"] = True
        _BACKFILL_STATUS["last_trigger"] = trigger
        _BACKFILL_STATUS["last_error"] = None
        try:
            schema_ok = await asyncio.to_thread(_check_schema_ready)
            if not schema_ok:
                result = {
                    "ok": False,
                    "skipped": True,
                    "reason": "MSSQL tables not initialized yet",
                }
                _BACKFILL_STATUS["last_result"] = result
                return result

            districts = load_districts_metadata(metadata_path)
            coverage = await asyncio.to_thread(_inspect_existing_mssql_coverage, window_start_lon, window_end_lon)

            api_dom_rows, api_dist_rows, api_stats = await _build_api_backfill_rows(
                start_date=s_date,
                end_date=e_date,
                window_start_lon=window_start_lon,
                window_end_lon=window_end_lon,
                now_lon=now_lon,
                districts=districts,
                coverage=coverage,
                include_districts=include_districts,
                allow_traffic_model=eff_allow_traffic_model,
                http_client=http_client,
            )

            if api_dom_rows or api_dist_rows:
                await asyncio.to_thread(
                    _write_backfill_rows,
                    domain_rows=api_dom_rows,
                    district_rows=api_dist_rows,
                )

            result = {
                "ok": True,
                "trigger": trigger,
                "source_mode": source_mode,
                "allow_traffic_model": eff_allow_traffic_model,
                "include_districts": include_districts,
                "range": {
                    "start_date": s_date.isoformat(),
                    "end_date": e_date.isoformat(),
                    "window_start_london": window_start_lon.isoformat(),
                    "window_end_london": window_end_lon.isoformat(),
                },
                "api_hours_filled": api_stats["api_hours_filled"],
                "api_sources_used": api_stats["api_sources_used"],
                "domain_rows_inserted": len(api_dom_rows),
                "district_rows_inserted": len(api_dist_rows),
                "total_rows_inserted": len(api_dom_rows) + len(api_dist_rows),
            }
            _BACKFILL_STATUS["last_run_at"] = datetime.now(timezone.utc).isoformat()
            _BACKFILL_STATUS["last_result"] = result

            logger.info(
                "MSSQL backfill [%s] done (%s..%s) | api_hours=%d | inserted=%d rows (%d dom + %d dist)",
                trigger,
                s_date.isoformat(),
                e_date.isoformat(),
                result["api_hours_filled"],
                result["total_rows_inserted"],
                result["domain_rows_inserted"],
                result["district_rows_inserted"],
            )
            return result
        except Exception as exc:
            _BACKFILL_STATUS["last_run_at"] = datetime.now(timezone.utc).isoformat()
            _BACKFILL_STATUS["last_error"] = str(exc)
            logger.warning("MSSQL backfill sync failed (%s): %s", trigger, exc)
            raise
        finally:
            _BACKFILL_STATUS["running"] = False
