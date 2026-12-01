"""DESNZ-calibrated Greater London Borough Regional Energy Load Model.

Distributes live/historical Greater London total electricity demand (calibrated to
Elexon BMRS GB national demand * 13.5% London share) across the 32 London boroughs
using:
  1. DESNZ sub-national annual electricity consumption weights (sum = 1.0000).
  2. Borough sectoral composition: domestic, commercial/non-domestic, and 24/7 baseload
     (data centres, Heathrow aviation, continuous industrial/logistics).
  3. Elexon Profile Class inspired hourly weekday/weekend sectoral load curves.
  4. Weather sensitivity via Heating Degree-Days (HDD < 14°C) and Cooling Degree-Days
     (CDD > 21°C).
  5. Exact city-wide mass conservation: dynamic weights are normalized every tick/hour
     so the sum of all 32 boroughs equals ``london_total_mw``.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

LONDON_ENERGY_SHARE = 0.135  # Greater London ~13.5% of GB electricity demand (DESNZ)
MIN_DISTRICT_LOAD_MW = 15.0  # Physical safety floor for smallest outer boroughs at night
LONDON_TZ = ZoneInfo("Europe/London")

# 24-hour relative sectoral load profiles (hour 0..23, UK Elexon Profile Classes 1-4 inspired)
# Domestic: low overnight, morning breakfast ramp (07-09), daytime dip, strong evening peak (17-20)
DOMESTIC_WEEKDAY: tuple[float, ...] = (
    0.72, 0.65, 0.62, 0.60, 0.61, 0.68,
    0.84, 1.02, 1.08, 0.98, 0.90, 0.87,
    0.88, 0.87, 0.88, 0.96, 1.14, 1.32,
    1.42, 1.38, 1.26, 1.12, 0.96, 0.82,
)
DOMESTIC_WEEKEND: tuple[float, ...] = (
    0.76, 0.68, 0.64, 0.62, 0.62, 0.66,
    0.74, 0.86, 0.98, 1.10, 1.14, 1.12,
    1.10, 1.08, 1.08, 1.12, 1.22, 1.34,
    1.38, 1.34, 1.24, 1.12, 0.98, 0.84,
)

# Commercial / Offices / Retail: sharp weekday working-hour plateau (09-17), much lower weekends
COMMERCIAL_WEEKDAY: tuple[float, ...] = (
    0.60, 0.58, 0.57, 0.57, 0.58, 0.64,
    0.78, 0.98, 1.20, 1.34, 1.40, 1.42,
    1.42, 1.40, 1.38, 1.36, 1.28, 1.14,
    0.98, 0.86, 0.78, 0.72, 0.66, 0.62,
)
COMMERCIAL_WEEKEND: tuple[float, ...] = (
    0.58, 0.56, 0.55, 0.55, 0.56, 0.58,
    0.62, 0.68, 0.76, 0.84, 0.92, 0.96,
    0.98, 0.98, 0.96, 0.94, 0.90, 0.84,
    0.78, 0.74, 0.70, 0.66, 0.62, 0.60,
)

# 24/7 Baseload (data centres, Heathrow aviation, continuous industrial/logistics)
BASELOAD_WEEKDAY: tuple[float, ...] = (
    0.95, 0.94, 0.93, 0.93, 0.94, 0.96,
    0.99, 1.02, 1.04, 1.05, 1.05, 1.05,
    1.05, 1.05, 1.05, 1.04, 1.03, 1.02,
    1.00, 0.99, 0.98, 0.97, 0.96, 0.95,
)
BASELOAD_WEEKEND: tuple[float, ...] = (
    0.95, 0.94, 0.93, 0.93, 0.94, 0.95,
    0.97, 0.99, 1.01, 1.02, 1.02, 1.02,
    1.02, 1.02, 1.02, 1.01, 1.00, 0.99,
    0.98, 0.97, 0.97, 0.96, 0.96, 0.95,
)


def sector_multipliers(
    hour: int,
    weekday: int,
    temp_c: float | None = None,
) -> tuple[float, float, float]:
    """Return (domestic_mult, commercial_mult, baseload_mult) for London local hour/weekday & temperature."""
    h = int(hour) % 24
    is_weekend = int(weekday) >= 5

    f_dom = DOMESTIC_WEEKEND[h] if is_weekend else DOMESTIC_WEEKDAY[h]
    f_com = COMMERCIAL_WEEKEND[h] if is_weekend else COMMERCIAL_WEEKDAY[h]
    f_base = BASELOAD_WEEKEND[h] if is_weekend else BASELOAD_WEEKDAY[h]

    if temp_c is not None:
        t = float(temp_c)
        # Heating Degree-Day response (electric heating / heat pumps below 14°C)
        if t < 14.0:
            hdd = min(18.0, 14.0 - t)
            f_dom *= 1.0 + 0.012 * hdd
            f_com *= 1.0 + 0.006 * hdd
            f_base *= 1.0 + 0.002 * hdd
        # Cooling Degree-Day response (commercial HVAC & data-centre chillers above 21°C)
        elif t > 21.0:
            cdd = min(16.0, t - 21.0)
            f_dom *= 1.0 + 0.005 * cdd
            f_com *= 1.0 + 0.018 * cdd
            f_base *= 1.0 + 0.010 * cdd

    return f_dom, f_com, f_base


def compute_dynamic_district_weights(
    districts: list[dict[str, Any]],
    hour: int,
    weekday: int,
    temp_by_district: dict[str, float] | None = None,
    default_temp_c: float | None = None,
) -> dict[str, float]:
    """Compute normalized dynamic energy shares across all boroughs (exact sum = 1.0)."""
    if not districts:
        return {}

    n = len(districts)
    raw_scores: dict[str, float] = {}
    total_raw = 0.0

    for d in districts:
        did = str(d["district_id"])
        base_weight = max(1e-6, float(d.get("energy_weight", 1.0 / n)))
        prof = d.get("energy_profile") or {}
        dom_s = float(prof.get("domestic_share", 0.45))
        com_s = float(prof.get("commercial_share", 0.45))
        base_s = float(prof.get("baseload_share", 0.10))
        prof_sum = dom_s + com_s + base_s
        if prof_sum > 0:
            dom_s /= prof_sum
            com_s /= prof_sum
            base_s /= prof_sum

        temp_c = None
        if temp_by_district and did in temp_by_district:
            temp_c = temp_by_district[did]
        elif default_temp_c is not None:
            temp_c = float(default_temp_c) + float(d.get("temp_offset_c", 0.0))

        f_dom, f_com, f_base = sector_multipliers(hour, weekday, temp_c)
        score = base_weight * (dom_s * f_dom + com_s * f_com + base_s * f_base)
        raw_scores[did] = score
        total_raw += score

    if total_raw <= 0:
        equal = 1.0 / n
        return {str(d["district_id"]): equal for d in districts}

    return {did: score / total_raw for did, score in raw_scores.items()}


def compute_district_loads_mw(
    london_total_mw: float,
    districts: list[dict[str, Any]],
    hour: int,
    weekday: int,
    temp_by_district: dict[str, float] | None = None,
    default_temp_c: float | None = None,
) -> dict[str, float]:
    """Compute expected MW per borough with exact conservation of ``london_total_mw``."""
    weights = compute_dynamic_district_weights(
        districts=districts,
        hour=hour,
        weekday=weekday,
        temp_by_district=temp_by_district,
        default_temp_c=default_temp_c,
    )
    if not weights:
        return {}

    total_mw = max(0.0, float(london_total_mw))
    raw_loads = {did: max(MIN_DISTRICT_LOAD_MW, total_mw * w) for did, w in weights.items()}
    # Preserve exact sum when total_mw is above the aggregate safety floor
    min_total = MIN_DISTRICT_LOAD_MW * len(weights)
    if total_mw > min_total:
        clamped_sum = sum(raw_loads.values())
        if abs(clamped_sum - total_mw) > 1e-6:
            # Redistribute any tiny floor excess proportionally across unclamped boroughs
            unclamped = {did: v for did, v in raw_loads.items() if v > MIN_DISTRICT_LOAD_MW + 1e-6}
            excess = clamped_sum - total_mw
            unclamped_excess_cap = sum(v - MIN_DISTRICT_LOAD_MW for v in unclamped.values())
            if unclamped_excess_cap > 0 and excess > 0:
                for did, v in unclamped.items():
                    share = (v - MIN_DISTRICT_LOAD_MW) / unclamped_excess_cap
                    raw_loads[did] = max(MIN_DISTRICT_LOAD_MW, v - excess * share)

    return {did: round(val, 2) for did, val in raw_loads.items()}


def london_local_hour_weekday(now: datetime | None = None) -> tuple[int, int]:
    """Return (hour, weekday) in Europe/London local time."""
    local_dt = (now or datetime.now(timezone.utc)).astimezone(LONDON_TZ)
    return local_dt.hour, local_dt.weekday()
