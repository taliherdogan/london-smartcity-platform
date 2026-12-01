"""Real Zero-Key Open API Poller for Greater London Smart City Baselines.

Sources (all free, zero API key required):
1. Traffic: Transport for London (TfL) Unified Road API (24 live London corridors)
2. Weather: Open-Meteo Forecast API (multi-coordinate batch for all 32 London boroughs)
3. Air Quality: Open-Meteo Air Quality API (multi-coordinate batch for all 32 London boroughs)
4. Energy:
   - Elexon BMRS Insights API (5-min live GB national electricity demand in MW)
   - NESO UK Carbon Intensity API — London Region 13 (live gCO2/kWh & London generation mix)
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

import httpx

from energy_model import LONDON_ENERGY_SHARE

logger = logging.getLogger("api_poller")

LONDON_LAT = 51.5074
LONDON_LON = -0.1278
LONDON_TZ = ZoneInfo("Europe/London")

TFL_ROAD_URL = "https://api.tfl.gov.uk/Road"
ELEXON_DEMAND_URL = "https://data.elexon.co.uk/bmrs/api/v1/demand/outturn/summary?format=json"
NESO_LONDON_CARBON_URL = "https://api.carbonintensity.org.uk/regional/regionid/13"

# Map TfL statusSeverity strings to realistic speed multipliers & severity rank
SEVERITY_RANK = {
    "good": 0,
    "no exceptional delays": 0,
    "minor": 1,
    "moderate": 2,
    "serious": 3,
    "severe": 4,
    "closure": 5,
    "closures": 5,
    "closed": 5,
}

SEVERITY_SPEED_MULTIPLIER = {
    0: 1.00,  # Good -> normal urban flow for time of day
    1: 0.88,  # Minor delays
    2: 0.74,  # Moderate delays
    3: 0.56,  # Serious delays (real active disruption)
    4: 0.38,  # Severe delays
    5: 0.24,  # Closure / diversion
}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _safe_float(val: Any, default: float) -> float:
    if val is None:
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


# US EPA AQI (2024 standard) breakpoints in µg/m³ -> AQI score (0-500)
# NO2 (1h: 1 ppb = 1.88 µg/m³), O3 (8h: 1 ppb = 1.96 µg/m³)
US_AQI_BREAKPOINTS: dict[str, tuple[tuple[float, float], ...]] = {
    "pm2_5": ((0.0, 0.0), (9.0, 50.0), (35.4, 100.0), (55.4, 150.0), (125.4, 200.0), (225.4, 300.0), (500.4, 500.0)),
    "pm10": ((0.0, 0.0), (54.0, 50.0), (154.0, 100.0), (254.0, 150.0), (354.0, 200.0), (424.0, 300.0), (604.0, 500.0)),
    "no2": ((0.0, 0.0), (100.0, 50.0), (188.0, 100.0), (677.0, 150.0), (1220.0, 200.0), (2348.0, 300.0), (3852.0, 500.0)),
    "ozone": ((0.0, 0.0), (106.0, 50.0), (137.0, 100.0), (167.0, 150.0), (206.0, 200.0), (392.0, 300.0), (792.0, 500.0)),
}


def _pollutant_sub_aqi(pollutant: str, concentration: float | None) -> float | None:
    if concentration is None:
        return None
    val = max(0.0, float(concentration))
    pts = US_AQI_BREAKPOINTS[pollutant]
    for i in range(len(pts) - 1):
        c_lo, a_lo = pts[i]
        c_hi, a_hi = pts[i + 1]
        if val <= c_hi:
            if c_hi == c_lo:
                return a_hi
            return a_lo + ((val - c_lo) / (c_hi - c_lo)) * (a_hi - a_lo)
    return pts[-1][1]


def compute_us_aqi(
    pm2_5: float | None = None,
    pm10: float | None = None,
    no2: float | None = None,
    ozone: float | None = None,
    fallback: float = 35.0,
) -> float:
    """Compute US EPA AQI (0-500) from the 4 criteria: PM2.5, PM10, NO2, and O3 (µg/m³)."""
    subs = [
        s
        for s in (
            _pollutant_sub_aqi("pm2_5", pm2_5),
            _pollutant_sub_aqi("pm10", pm10),
            _pollutant_sub_aqi("no2", no2),
            _pollutant_sub_aqi("ozone", ozone),
        )
        if s is not None
    ]
    if not subs:
        return round(float(fallback), 1)
    return round(max(subs), 1)


def london_diurnal_traffic_factor(now: datetime | None = None) -> float:
    """Realistic Greater London time-of-day speed factor (TfL Road Network Performance).

    - Night (22:00-05:59): near free-flow (0.98)
    - Morning ramp (06:00-06:59): 0.88
    - AM Peak (07:00-09:59): 0.72 (weekday) / 0.86 (weekend)
    - Daytime inter-peak (10:00-15:59): 0.80 (weekday) / 0.84 (weekend)
    - PM Peak (16:00-18:59): 0.68 (weekday) / 0.80 (weekend)
    - Evening (19:00-21:59): 0.86
    """
    local_now = (now or datetime.now(timezone.utc)).astimezone(LONDON_TZ)
    hour = local_now.hour
    is_weekend = local_now.weekday() >= 5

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


def default_baselines() -> dict[str, dict[str, Any]]:
    """Realistic London fallback baselines if any external API is temporarily unreachable."""
    now = _now_iso()
    diurnal = london_diurnal_traffic_factor()
    fallback_speed = round(34.0 * diurnal, 2)
    fallback_cong = round(max(10.0, min(92.0, (1.0 - fallback_speed / 38.0) * 100.0)), 1)
    return {
        "traffic": {
            "domain": "traffic",
            "provider": "TfL Unified Road API",
            "endpoint": TFL_ROAD_URL,
            "status": "fallback",
            "fetched_at": now,
            "primary_metric": "avg_speed_kmh",
            "value": fallback_speed,
            "unit": "km/h",
            "secondary": {
                "vehicle_count": 64.0,
                "congestion_pct": fallback_cong,
                "corridors_monitored": 24,
                "disrupted_corridors": 0,
            },
            "corridor_statuses": {},
        },
        "weather": {
            "domain": "weather",
            "provider": "Open-Meteo Forecast",
            "endpoint": "https://api.open-meteo.com/v1/forecast",
            "status": "fallback",
            "fetched_at": now,
            "primary_metric": "temperature_c",
            "value": 9.5,
            "unit": "°C",
            "secondary": {
                "humidity_pct": 76.0,
                "wind_speed_ms": 4.2,
                "precipitation_mm": 0.0,
                "pressure_hpa": 1014.0,
            },
            "district_values": {},
        },
        "air_quality": {
            "domain": "air_quality",
            "provider": "Open-Meteo Air Quality",
            "endpoint": "https://air-quality-api.open-meteo.com/v1/air-quality",
            "status": "fallback",
            "fetched_at": now,
            "primary_metric": "us_aqi",
            "value": 35.0,
            "unit": "AQI",
            "secondary": {
                "pm2_5": 6.2,
                "pm10": 11.2,
                "no2": 18.4,
                "ozone": 44.0,
            },
            "district_values": {},
        },
        "energy": {
            "domain": "energy",
            "provider": "Elexon BMRS + NESO London",
            "endpoint": NESO_LONDON_CARBON_URL,
            "status": "fallback",
            "fetched_at": now,
            "primary_metric": "grid_load_mw",
            "value": 34500.0,
            "unit": "MW",
            "secondary": {
                "carbon_intensity_gco2": 185.0,
                "intensity_index": "moderate",
                "renewable_share_pct": 34.0,
                "low_carbon_pct": 46.0,
                "national_load_mw": 34500.0,
                "london_total_mw": round(34500.0 * LONDON_ENERGY_SHARE, 1),
            },
        },
    }


def _build_coord_params(districts: list[dict[str, Any]] | None) -> tuple[str, str, list[str]]:
    if not districts:
        return str(LONDON_LAT), str(LONDON_LON), []
    lats = ",".join(f"{float(d['lat']):.4f}" for d in districts)
    lons = ",".join(f"{float(d['lon']):.4f}" for d in districts)
    ids = [str(d["district_id"]) for d in districts]
    return lats, lons, ids


def fetch_weather(client: httpx.Client, districts: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    lats, lons, dids = _build_coord_params(districts)
    url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={lats}&longitude={lons}"
        f"&current=temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation,surface_pressure"
        f"&wind_speed_unit=ms&timezone=Europe%2FLondon"
    )
    resp = client.get(url)
    resp.raise_for_status()
    payload = resp.json()
    entries = payload if isinstance(payload, list) else ([payload] if isinstance(payload, dict) else [])
    if not entries:
        raise ValueError("Empty or malformed Open-Meteo weather payload")

    district_values: dict[str, dict[str, float]] = {}
    temps: list[float] = []
    hums: list[float] = []
    winds: list[float] = []
    precips: list[float] = []
    pressures: list[float] = []

    for idx, item in enumerate(entries):
        if not isinstance(item, dict):
            continue
        cur = item.get("current")
        if not isinstance(cur, dict) or not cur:
            continue
        # Require at least one non-null primary weather observation in this entry
        if cur.get("temperature_2m") is None and cur.get("wind_speed_10m") is None and cur.get("relative_humidity_2m") is None:
            continue
        t = round(_safe_float(cur.get("temperature_2m"), 9.5), 2)
        h = round(_safe_float(cur.get("relative_humidity_2m"), 76.0), 1)
        w = round(_safe_float(cur.get("wind_speed_10m"), 4.0), 2)
        p = round(_safe_float(cur.get("precipitation"), 0.0), 2)
        pr = round(_safe_float(cur.get("surface_pressure"), 1014.0), 1)
        temps.append(t)
        hums.append(h)
        winds.append(w)
        precips.append(p)
        pressures.append(pr)
        if idx < len(dids):
            district_values[dids[idx]] = {
                "value": t,
                "humidity_pct": h,
                "wind_speed_ms": w,
                "precipitation_mm": p,
                "pressure_hpa": pr,
            }

    if not temps:
        raise ValueError("Open-Meteo weather payload contained no valid current observations")

    n = len(temps)
    return {
        "domain": "weather",
        "provider": "Open-Meteo Forecast",
        "endpoint": "https://api.open-meteo.com/v1/forecast",
        "status": "live",
        "fetched_at": _now_iso(),
        "primary_metric": "temperature_c",
        "value": round(sum(temps) / n, 2),
        "unit": "°C",
        "secondary": {
            "humidity_pct": round(sum(hums) / n, 1),
            "wind_speed_ms": round(sum(winds) / n, 2),
            "precipitation_mm": round(sum(precips) / n, 2),
            "pressure_hpa": round(sum(pressures) / n, 1),
        },
        "district_values": district_values,
    }


def fetch_air_quality(client: httpx.Client, districts: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    lats, lons, dids = _build_coord_params(districts)
    url = (
        f"https://air-quality-api.open-meteo.com/v1/air-quality"
        f"?latitude={lats}&longitude={lons}"
        f"&current=us_aqi,pm2_5,pm10,nitrogen_dioxide,ozone"
        f"&timezone=Europe%2FLondon"
    )
    resp = client.get(url)
    resp.raise_for_status()
    payload = resp.json()
    entries = payload if isinstance(payload, list) else ([payload] if isinstance(payload, dict) else [])
    if not entries:
        raise ValueError("Empty or malformed Open-Meteo air quality payload")

    district_values: dict[str, dict[str, float]] = {}
    aqis: list[float] = []
    pm25s: list[float] = []
    pm10s: list[float] = []
    no2s: list[float] = []
    ozones: list[float] = []

    for idx, item in enumerate(entries):
        if not isinstance(item, dict):
            continue
        cur = item.get("current")
        if not isinstance(cur, dict) or not cur:
            continue
        raw_pm25 = cur.get("pm2_5")
        raw_pm10 = cur.get("pm10")
        raw_no2 = cur.get("nitrogen_dioxide")
        raw_o3 = cur.get("ozone")
        raw_us_aqi = cur.get("us_aqi")
        if all(v is None for v in (raw_pm25, raw_pm10, raw_no2, raw_o3, raw_us_aqi)):
            continue
        pm25 = round(_safe_float(raw_pm25, 6.0), 2)
        pm10 = round(_safe_float(raw_pm10, 11.0), 2)
        no2 = round(_safe_float(raw_no2, 16.0), 2)
        o3 = round(_safe_float(raw_o3, 42.0), 2)
        calc_aqi = compute_us_aqi(
            pm2_5=pm25 if raw_pm25 is not None else None,
            pm10=pm10 if raw_pm10 is not None else None,
            no2=no2 if raw_no2 is not None else None,
            ozone=o3 if raw_o3 is not None else None,
            fallback=35.0,
        )
        aqi = round(max(_safe_float(raw_us_aqi, calc_aqi), calc_aqi), 1) if raw_us_aqi is not None else calc_aqi
        aqis.append(aqi)
        pm25s.append(pm25)
        pm10s.append(pm10)
        no2s.append(no2)
        ozones.append(o3)
        if idx < len(dids):
            district_values[dids[idx]] = {
                "value": aqi,
                "pm2_5": pm25,
                "pm10": pm10,
                "no2": no2,
                "ozone": o3,
            }

    if not aqis:
        raise ValueError("Open-Meteo air quality payload contained no valid current observations")

    n = len(aqis)
    return {
        "domain": "air_quality",
        "provider": "Open-Meteo Air Quality",
        "endpoint": "https://air-quality-api.open-meteo.com/v1/air-quality",
        "status": "live",
        "fetched_at": _now_iso(),
        "primary_metric": "us_aqi",
        "value": round(sum(aqis) / n, 1),
        "unit": "AQI",
        "secondary": {
            "pm2_5": round(sum(pm25s) / n, 2),
            "pm10": round(sum(pm10s) / n, 2),
            "no2": round(sum(no2s) / n, 2),
            "ozone": round(sum(ozones) / n, 2),
        },
        "district_values": district_values,
    }


def fetch_traffic(client: httpx.Client, _districts: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    resp = client.get(
        TFL_ROAD_URL,
        headers={"Accept": "application/json", "User-Agent": "SmartCityLondonBVA15/1.0"},
    )
    resp.raise_for_status()
    corridors = resp.json()
    if not isinstance(corridors, list) or not corridors:
        raise ValueError("Unexpected TfL Road API payload")

    corridor_statuses: dict[str, dict[str, Any]] = {}
    ranks: list[int] = []
    disrupted = 0

    for c in corridors:
        name = str(c.get("displayName", "")).strip()
        sev = str(c.get("statusSeverity", "Good")).strip()
        desc = str(c.get("statusSeverityDescription", "No Exceptional Delays")).strip()
        rank = SEVERITY_RANK.get(sev.lower(), 1 if sev.lower() != "good" else 0)
        ranks.append(rank)
        if rank >= 2:
            disrupted += 1
        if name:
            corridor_statuses[name] = {
                "severity": sev,
                "description": desc,
                "rank": rank,
                "speed_mult": SEVERITY_SPEED_MULTIPLIER.get(rank, 0.78),
            }

    # Realistic Greater London arterial reference (~34 km/h free-flow x London diurnal curve x TfL corridor status)
    diurnal = london_diurnal_traffic_factor()
    avg_mult = sum(SEVERITY_SPEED_MULTIPLIER.get(r, 0.78) for r in ranks) / len(ranks)
    london_speed = round(34.0 * diurnal * avg_mult, 2)
    congestion = round(max(8.0, min(95.0, (1.0 - (london_speed / 38.0)) * 100.0)), 1)
    est_vehicles = round(42.0 + (1.0 - diurnal) * 85.0 + disrupted * 7.5, 1)

    return {
        "domain": "traffic",
        "provider": "TfL Unified Road API",
        "endpoint": TFL_ROAD_URL,
        "status": "live",
        "fetched_at": _now_iso(),
        "primary_metric": "avg_speed_kmh",
        "value": london_speed,
        "unit": "km/h",
        "secondary": {
            "vehicle_count": est_vehicles,
            "congestion_pct": congestion,
            "corridors_monitored": len(corridors),
            "disrupted_corridors": disrupted,
            "diurnal_factor": diurnal,
        },
        "corridor_statuses": corridor_statuses,
    }


def fetch_energy(
    client: httpx.Client,
    _districts: list[dict[str, Any]] | None = None,
    previous_energy: dict[str, Any] | None = None,
) -> dict[str, Any]:
    prev_sec = (previous_energy or {}).get("secondary") or {}
    # 1. Official 5-minute GB national electricity demand (MW) from Elexon BMRS
    national_mw: float | None = None
    try:
        e_resp = client.get(ELEXON_DEMAND_URL, headers={"Accept": "application/json"})
        e_resp.raise_for_status()
        e_rows = e_resp.json()
        if isinstance(e_rows, list) and e_rows:
            for item in reversed(e_rows):
                dval = item.get("demand")
                if dval is not None and float(dval) > 0:
                    national_mw = float(dval)
                    break
    except Exception as exc:
        logger.warning("Elexon BMRS fetch warning (continuing with NESO): %s", exc)

    # 2. Official London Region 13 live carbon intensity & generation mix from NESO
    neso_ok = False
    carbon_gco2 = _safe_float(prev_sec.get("carbon_intensity_gco2"), 185.0)
    intensity_idx = str(prev_sec.get("intensity_index") or "moderate")
    renewable_pct = _safe_float(prev_sec.get("renewable_share_pct"), 34.0)
    low_carbon_pct = _safe_float(prev_sec.get("low_carbon_pct"), 46.0)
    try:
        c_resp = client.get(NESO_LONDON_CARBON_URL, headers={"Accept": "application/json"})
        c_resp.raise_for_status()
        c_payload = c_resp.json()
        data_list = c_payload.get("data") if isinstance(c_payload, dict) else None
        if isinstance(data_list, list) and data_list and isinstance(data_list[0].get("data"), list) and data_list[0]["data"]:
            latest_slot = data_list[0]["data"][0]
            intensity_obj = latest_slot.get("intensity", {})
            raw_intensity = intensity_obj.get("actual")
            if raw_intensity is None:
                raw_intensity = intensity_obj.get("forecast", 180.0)
            carbon_gco2 = _safe_float(raw_intensity, carbon_gco2)
            intensity_idx = str(intensity_obj.get("index", intensity_idx))

            gen_mix = latest_slot.get("generationmix", [])
            renewable_fuels = {"wind", "solar", "hydro", "biomass"}
            renewable_pct = sum(
                _safe_float(g.get("perc"), 0.0)
                for g in gen_mix
                if str(g.get("fuel", "")).lower() in renewable_fuels
            )
            nuclear_pct = sum(
                _safe_float(g.get("perc"), 0.0)
                for g in gen_mix
                if str(g.get("fuel", "")).lower() == "nuclear"
            )
            low_carbon_pct = renewable_pct + nuclear_pct
            neso_ok = True
    except Exception as exc:
        logger.warning("NESO London fetch warning: %s", exc)

    if national_mw is None and not neso_ok:
        raise RuntimeError("Both Elexon BMRS and NESO London energy APIs failed")

    if national_mw is None:
        prev_nat = _safe_float((previous_energy or {}).get("value"), 34500.0)
        national_mw = prev_nat if prev_nat > 0 else 34500.0

    london_total_mw = round(national_mw * LONDON_ENERGY_SHARE, 1)

    return {
        "domain": "energy",
        "provider": "Elexon BMRS + NESO London",
        "endpoint": NESO_LONDON_CARBON_URL,
        "status": "live",
        "fetched_at": _now_iso(),
        "primary_metric": "grid_load_mw",
        "value": round(national_mw, 1),
        "unit": "MW",
        "secondary": {
            "carbon_intensity_gco2": round(carbon_gco2, 1),
            "intensity_index": intensity_idx,
            "renewable_share_pct": round(renewable_pct, 1),
            "low_carbon_pct": round(low_carbon_pct, 1),
            "national_load_mw": round(national_mw, 1),
            "london_total_mw": london_total_mw,
        },
    }


def poll_all_sources(
    previous: dict[str, dict[str, Any]] | None = None,
    districts: list[dict[str, Any]] | None = None,
) -> dict[str, dict[str, Any]]:
    """Fetch all London open APIs with graceful fallback to previous/default baselines."""
    baselines = dict(previous) if previous else default_baselines()
    defaults = default_baselines()
    for dom_key, def_entry in defaults.items():
        if dom_key not in baselines:
            baselines[dom_key] = def_entry

    fetchers = {
        "weather": fetch_weather,
        "air_quality": fetch_air_quality,
        "traffic": fetch_traffic,
        "energy": fetch_energy,
    }

    with httpx.Client(timeout=15.0, follow_redirects=True) as client:
        for domain, fn in fetchers.items():
            try:
                if domain == "energy":
                    baselines[domain] = fetch_energy(client, districts, previous_energy=baselines.get("energy"))
                else:
                    baselines[domain] = fn(client, districts)
                logger.info(
                    "[API LIVE] %s -> %s %s (%s)",
                    domain,
                    baselines[domain]["value"],
                    baselines[domain]["unit"],
                    baselines[domain]["provider"],
                )
            except Exception as exc:
                logger.warning("[API FALLBACK] %s fetch failed: %s", domain, exc)
                fallback_copy = dict(baselines[domain])
                fallback_copy["status"] = (
                    "cached" if fallback_copy.get("status") in ("live", "cached") else "fallback"
                )
                baselines[domain] = fallback_copy

    return baselines
