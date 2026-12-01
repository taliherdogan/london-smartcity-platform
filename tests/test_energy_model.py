from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services" / "generator"))

import energy_model as gen_energy  # noqa: E402

METADATA_PATH = ROOT / "data" / "metadata" / "london_districts.json"


def _load_districts() -> list[dict]:
    return json.loads(METADATA_PATH.read_text(encoding="utf-8"))


def test_desnz_metadata_weights_and_profiles_are_valid() -> None:
    districts = _load_districts()
    assert len(districts) == 32
    weight_sum = sum(float(d["energy_weight"]) for d in districts)
    assert abs(weight_sum - 1.0) < 1e-6

    by_id = {d["district_id"]: d for d in districts}
    # Westminster > Tower Hamlets > Hillingdon > Kingston (DESNZ hierarchy)
    assert by_id["westminster"]["energy_weight"] > by_id["tower_hamlets"]["energy_weight"]
    assert by_id["tower_hamlets"]["energy_weight"] > by_id["hillingdon"]["energy_weight"]
    assert by_id["hillingdon"]["energy_weight"] > by_id["kingston"]["energy_weight"]

    for d in districts:
        prof = d["energy_profile"]
        total_s = prof["domestic_share"] + prof["commercial_share"] + prof["baseload_share"]
        assert abs(total_s - 1.0) < 1e-6


def test_mass_conservation_across_all_hours_and_temperatures() -> None:
    districts = _load_districts()
    for london_mw in (2800.0, 4650.0, 6200.0):
        for hour, weekday, temp_c in (
            (3, 2, 4.0),    # Wednesday 03:00 cold night
            (11, 2, 16.0),  # Wednesday 11:00 business peak
            (19, 6, 2.0),   # Sunday 19:00 cold domestic peak
            (15, 2, 31.0),  # Wednesday 15:00 summer heatwave
        ):
            loads = gen_energy.compute_district_loads_mw(
                london_total_mw=london_mw,
                districts=districts,
                hour=hour,
                weekday=weekday,
                default_temp_c=temp_c,
            )
            assert len(loads) == 32
            assert all(v >= gen_energy.MIN_DISTRICT_LOAD_MW for v in loads.values())
            # Sum of 32 rounded borough loads matches london_total_mw within rounding tolerance
            assert abs(sum(loads.values()) - london_mw) <= 0.35


def test_sectoral_diurnal_and_weekend_shifts() -> None:
    districts = _load_districts()
    london_mw = 4500.0

    # Wednesday 11:00 (business hours) vs Sunday 19:00 (domestic evening)
    wed_11 = gen_energy.compute_district_loads_mw(london_mw, districts, hour=11, weekday=2, default_temp_c=15.0)
    sun_19 = gen_energy.compute_district_loads_mw(london_mw, districts, hour=19, weekday=6, default_temp_c=15.0)

    # Commercial-heavy Westminster has a higher share on Wednesday midday than Sunday evening
    assert wed_11["westminster"] > sun_19["westminster"]
    # Residential-heavy Bromley has a higher share on Sunday evening than Wednesday midday
    assert sun_19["bromley"] > wed_11["bromley"]

    # At 03:00 AM, 24/7 aviation/data-centre Hillingdon gains relative share vs midday
    wed_03 = gen_energy.compute_district_loads_mw(london_mw, districts, hour=3, weekday=2, default_temp_c=15.0)
    assert (wed_03["hillingdon"] / london_mw) > (wed_11["hillingdon"] / london_mw)


def test_temperature_hdd_and_cdd_sensitivity() -> None:
    districts = _load_districts()
    london_mw = 4800.0

    # Cold snap (0°C) boosts domestic-heavy Bromley relative to mild (16°C)
    mild = gen_energy.compute_district_loads_mw(london_mw, districts, hour=18, weekday=2, default_temp_c=16.0)
    cold = gen_energy.compute_district_loads_mw(london_mw, districts, hour=18, weekday=2, default_temp_c=0.0)
    assert cold["bromley"] > mild["bromley"]

    # Heatwave (32°C) boosts commercial-heavy Westminster relative to mild (16°C)
    mild_day = gen_energy.compute_district_loads_mw(london_mw, districts, hour=14, weekday=2, default_temp_c=16.0)
    hot_day = gen_energy.compute_district_loads_mw(london_mw, districts, hour=14, weekday=2, default_temp_c=32.0)
    assert hot_day["westminster"] > mild_day["westminster"]


def test_generator_and_backend_energy_models_are_identical() -> None:
    gen_src = (ROOT / "services" / "generator" / "energy_model.py").read_text(encoding="utf-8")
    be_src = (ROOT / "services" / "backend" / "energy_model.py").read_text(encoding="utf-8")
    assert gen_src == be_src
