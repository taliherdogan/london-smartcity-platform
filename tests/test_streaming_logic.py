from __future__ import annotations

import sys
import types
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services" / "spark_processor"))


def _install_pyspark_stubs_if_missing() -> None:
    """Allow unit testing pure Python anomaly & threshold functions without a local JVM/PySpark install."""
    try:
        import pyspark  # noqa: F401
        return
    except ImportError:
        pass

    pyspark_mod = types.ModuleType("pyspark")
    setattr(pyspark_mod, "StorageLevel", types.SimpleNamespace(MEMORY_AND_DISK="MEMORY_AND_DISK"))

    sql_mod = types.ModuleType("pyspark.sql")
    setattr(sql_mod, "DataFrame", Any)
    setattr(sql_mod, "SparkSession", Any)
    setattr(sql_mod, "functions", types.ModuleType("pyspark.sql.functions"))

    types_mod = types.ModuleType("pyspark.sql.types")
    for cls_name in (
        "BooleanType",
        "DoubleType",
        "LongType",
        "MapType",
        "StringType",
        "StructField",
        "StructType",
    ):
        setattr(types_mod, cls_name, lambda *args, **kwargs: None)

    sys.modules["pyspark"] = pyspark_mod
    sys.modules["pyspark.sql"] = sql_mod
    sys.modules["pyspark.sql.functions"] = getattr(sql_mod, "functions")
    sys.modules["pyspark.sql.types"] = types_mod


_install_pyspark_stubs_if_missing()
import streaming_app  # noqa: E402


@pytest.fixture(autouse=True)
def _reset_streaming_state() -> None:
    streaming_app.STATISTICAL_DETECTOR.reset()
    streaming_app.DISTRICT_ENERGY_BASE.clear()
    streaming_app.DISTRICT_ENERGY_BASE["westminster"] = 1000.0
    for dom in streaming_app.VALID_DOMAINS:
        streaming_app.LATEST_DOMAIN_DISTRICT_METRICS[dom] = {}


def test_iqr_warmup_fences_and_severity_grading() -> None:
    key = ("westminster", "traffic")
    # Warm up window (8 samples) without firing
    for val in [26.0, 27.0, 28.0, 28.5, 29.0, 30.0, 31.0, 32.0]:
        res = streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(key, val, min_iqr=2.0, direction="low")
        assert res["is_anomaly"] is False

    # Normal value inside IQR bounds should not trigger
    res_ok = streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(key, 28.2, min_iqr=2.0, direction="low")
    assert res_ok["is_anomaly"] is False
    assert res_ok["baseline_value"] is not None and 27.0 <= res_ok["baseline_value"] <= 31.0

    # Moderate drop between 1.5xIQR and 3.0xIQR should trigger warning
    res_warn = streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(key, 23.0, min_iqr=2.0, direction="low")
    assert res_warn["is_anomaly"] is True
    assert res_warn["severity"] == "warning"
    assert res_warn["method"] == "Çeyrekler Açıklığı (IQR)"
    assert res_warn["iqr_stats"] is not None
    assert res_warn["iqr_stats"]["q3"] > res_warn["iqr_stats"]["q1"]
    assert 1.5 <= res_warn["iqr_stats"]["iqr_multiplier"] < 3.0
    assert res_warn["iqr_stats"]["crit_low"] < res_warn["iqr_stats"]["warn_low"]
    assert res_warn["iqr_stats"]["crit_high"] > res_warn["iqr_stats"]["warn_high"]

    # Sharp drop below Q1 - 3.0*IQR should trigger critical anomaly without polluting window history
    res_crit = streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(key, 8.0, min_iqr=2.0, direction="low")
    assert res_crit["is_anomaly"] is True
    assert res_crit["severity"] == "critical"
    assert res_crit["iqr_stats"]["iqr_multiplier"] >= 3.0
    assert 8.0 not in streaming_app.WINDOW_HISTORY[key]


def test_iqr_adapts_on_sustained_regime_shift_but_not_injected() -> None:
    key = ("hammersmith", "air_quality")
    for _ in range(10):
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(key, 40.0, min_iqr=6.0, direction="high")

    # Injected anomalies must never shift the baseline
    for _ in range(6):
        res_inj = streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(
            key, 110.0, is_injected=True, min_iqr=6.0, direction="high"
        )
        assert res_inj["is_anomaly"] is True
        assert res_inj["severity"] == "critical"
    assert all(v == 40.0 for v in streaming_app.WINDOW_HISTORY[key])

    # Real sustained regime shift (40 -> 55 AQI, > Q3 + 1.5*6 = 49) should adapt and stop spamming
    hits = [
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(key, 55.0, min_iqr=6.0, direction="high")["is_anomaly"]
        for _ in range(8)
    ]
    assert hits[0] is True
    assert hits[-1] is False
    assert 55.0 in streaming_app.WINDOW_HISTORY[key]


def test_iqr_traffic_thresholds_and_zero_iqr_floor_protection() -> None:
    # Cold start with empty district history must NOT trigger
    res_cold = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="westminster",
        avg_val=10.0,
        secondary={"affected_roads": ["A40"]},
        district_meta={"free_flow_kmh": 32.0},
        spatial_peers={},
        is_injected=False,
    )
    assert res_cold is None

    # Flat window at 25.0 km/h (raw IQR = 0.0 -> effective min_iqr = 2.0)
    # Warning fence: 25.0 - 1.5*2.0 = 22.0
    for _ in range(10):
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(
            ("ealing", "traffic"), 25.0, min_iqr=2.0, direction="low"
        )

    # Small noise (23.5 km/h > 22.0) -> Normal (protected by min_iqr floor)
    res_small = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="ealing",
        avg_val=23.5,
        secondary={"affected_roads": ["North Circular (A406)"]},
        district_meta={"free_flow_kmh": 32.0},
        spatial_peers={},
        is_injected=True,
    )
    assert res_small is None

    # Below 1.5x IQR (20.5 km/h) -> Warning
    res_warn = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="ealing",
        avg_val=20.5,
        secondary={"affected_roads": ["North Circular (A406)"]},
        district_meta={"free_flow_kmh": 32.0},
        spatial_peers={},
        is_injected=True,
    )
    assert res_warn is not None
    assert res_warn["severity"] == "warning"
    assert res_warn["method"] == "Çeyrekler Açıklığı (IQR)"
    assert res_warn["baseline_label"] == "IQR Normal Merkezi"
    assert res_warn["iqr_stats"]["warn_low"] == pytest.approx(22.0)
    assert res_warn["iqr_stats"]["crit_low"] == pytest.approx(19.0)

    # Below 3.0x IQR (15.0 km/h < 19.0) -> Critical
    res_deep = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="ealing",
        avg_val=15.0,
        secondary={"affected_roads": ["North Circular (A406)"]},
        district_meta={"free_flow_kmh": 32.0},
        spatial_peers={},
        is_injected=True,
    )
    assert res_deep is not None
    assert res_deep["severity"] == "critical"
    assert res_deep["threshold_label"] == "Q1 − 3.0×IQR Kritik"
    assert res_deep["direction"] == "low"
    assert "altına düştü" in res_deep["message"]


def test_iqr_energy_and_weather_detection() -> None:
    # Warm up energy for westminster around 220 MW (min_iqr = 220 * 0.06 = 13.2 MW)
    for val in [218.0, 222.0, 220.0, 219.0, 221.0, 220.0, 218.5, 221.5]:
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(("westminster", "energy"), val, min_iqr=13.2)

    res = streaming_app.evaluate_statistical_anomaly(
        domain="energy",
        district_id="westminster",
        avg_val=310.0,
        secondary={"expected_load_mw": 220.0, "london_total_mw": 3100.0},
        district_meta={"energy_weight": 0.07},
        spatial_peers={},
        is_injected=False,
    )
    assert res is not None
    assert res["severity"] == "critical"
    assert res["direction"] == "high"
    assert res["method"] == "Çeyrekler Açıklığı (IQR)"
    assert res["baseline_label"] == "IQR Normal Merkezi"
    assert res["iqr_stats"] is not None

    # Normal load must NOT trigger
    res_ok = streaming_app.evaluate_statistical_anomaly(
        domain="energy",
        district_id="westminster",
        avg_val=223.0,
        secondary={"expected_load_mw": 220.0, "london_total_mw": 3100.0},
        district_meta={"energy_weight": 0.07},
        spatial_peers={},
        is_injected=False,
    )
    assert res_ok is None

    # Warm up weather wind (4.0 m/s) and verify km/h scaled iqr_stats on wind spike
    for _ in range(10):
        streaming_app.evaluate_statistical_anomaly(
            domain="weather",
            district_id="camden",
            avg_val=12.0,
            secondary={"wind_speed_ms": 4.0},
            district_meta={},
            spatial_peers={},
            is_injected=False,
        )
    res_wind = streaming_app.evaluate_statistical_anomaly(
        domain="weather",
        district_id="camden",
        avg_val=12.0,
        secondary={"wind_speed_ms": 15.0},
        district_meta={},
        spatial_peers={},
        is_injected=True,
    )
    assert res_wind is not None
    assert res_wind["metric_label"] == "Rüzgar Hızı"
    assert res_wind["unit"] == "km/s"
    assert res_wind["severity"] == "critical"
    assert res_wind["iqr_stats"]["q1"] == pytest.approx(14.4)


def _make_row(domain: str, did: str, val: float, **extras: Any) -> dict[str, Any]:
    row: dict[str, Any] = {
        "domain": domain,
        "district_id": did,
        "avg_value": val,
        "min_value": val - 0.1,
        "max_value": val + 0.1,
        "metric_name": f"{domain}_metric",
        "unit": "u",
        "data_source": "test (live)",
        "avg_congestion_pct": None,
        "avg_vehicle_count": None,
        "disrupted_corridors": 0,
        "avg_humidity_pct": None,
        "avg_wind_speed_ms": None,
        "avg_pm2_5": None,
        "avg_pm10": None,
        "avg_no2": None,
        "avg_ozone": None,
        "avg_renewable_pct": None,
        "avg_low_carbon_pct": None,
        "avg_national_load_mw": None,
        "avg_london_total_mw": None,
        "avg_carbon_intensity": None,
    }
    row.update(extras)
    return row


def test_city_domain_summary_aggregates_all_32_districts_across_partial_batches() -> None:
    districts_by_id = {
        f"d{i:02d}": {"district_id": f"d{i:02d}", "energy_weight": 1.0 / 32.0}
        for i in range(32)
    }

    # Feed 4 partial batches of 8 districts each for all 4 domains
    for batch_idx in range(4):
        start = batch_idx * 8
        slice_ids = [f"d{i:02d}" for i in range(start, start + 8)]

        traffic_rows = [
            _make_row(
                "traffic",
                did,
                20.0 + idx,
                avg_congestion_pct=40.0 + idx,
                avg_vehicle_count=50.0 + idx,
                disrupted_corridors=2 if batch_idx < 3 else 1,
            )
            for idx, did in enumerate(slice_ids, start=start)
        ]
        weather_rows = [
            _make_row("weather", did, 5.0 + (idx % 4) * 0.4, avg_humidity_pct=80.0, avg_wind_speed_ms=4.5)
            for idx, did in enumerate(slice_ids, start=start)
        ]
        aq_rows = [
            _make_row(
                "air_quality",
                did,
                16.0 + idx,
                avg_pm2_5=4.0 + idx * 0.1,
                avg_pm10=8.0 + idx * 0.2,
                avg_no2=18.0 + idx * 0.5,
                avg_ozone=42.0 + idx * 0.25,
            )
            for idx, did in enumerate(slice_ids, start=start)
        ]
        energy_rows = [
            _make_row(
                "energy",
                did,
                100.0 + idx * 4.0,
                avg_renewable_pct=35.0,
                avg_low_carbon_pct=50.0,
                avg_national_load_mw=32000.0,
                avg_london_total_mw=4480.0,
                avg_carbon_intensity=140.0,
            )
            for idx, did in enumerate(slice_ids, start=start)
        ]

        t_sum = streaming_app.update_city_domain_summary("traffic", traffic_rows, 8, districts_by_id)
        w_sum = streaming_app.update_city_domain_summary("weather", weather_rows, 8, districts_by_id)
        a_sum = streaming_app.update_city_domain_summary("air_quality", aq_rows, 8, districts_by_id)
        e_sum = streaming_app.update_city_domain_summary("energy", energy_rows, 8, districts_by_id)

    assert t_sum is not None and w_sum is not None and a_sum is not None and e_sum is not None
    # After 4 batches, all 32 districts are covered for all 4 domains
    for s in (t_sum, w_sum, a_sum, e_sum):
        assert s["districts_covered"] == 32
        assert s["event_count"] == 8

    assert t_sum["avg_value"] == round(sum(20.0 + i for i in range(32)) / 32, 2)
    assert t_sum["secondary"]["disrupted_corridors"] == 1
    assert w_sum["avg_value"] == round(sum(5.0 + (i % 4) * 0.4 for i in range(32)) / 32, 2)
    assert w_sum["secondary"]["humidity_pct"] == 80.0
    assert a_sum["avg_value"] == round(sum(16.0 + i for i in range(32)) / 32, 2)
    assert a_sum["secondary"]["no2"] == round(sum(18.0 + i * 0.5 for i in range(32)) / 32, 2)
    assert a_sum["secondary"]["ozone"] == round(sum(42.0 + i * 0.25 for i in range(32)) / 32, 2)
    assert e_sum["avg_value"] == round(sum(100.0 + i * 4.0 for i in range(32)) / 32, 2)

    # A subsequent batch updating only the first 8 districts keeps all 32 districts in the city average
    next_weather = [
        _make_row("weather", f"d{i:02d}", 5.0 + (i % 4) * 0.4, avg_humidity_pct=80.0, avg_wind_speed_ms=4.5)
        for i in range(8)
    ]
    w_next = streaming_app.update_city_domain_summary("weather", next_weather, 8, districts_by_id)
    assert w_next is not None
    assert w_next["districts_covered"] == 32
    assert w_next["avg_value"] == w_sum["avg_value"]


def test_energy_peers_use_expected_mw() -> None:
    # Dynamic expected_load_mw must be preserved in DISTRICT_ENERGY_BASE & _build_spatial_peers
    districts_by_id = {
        "westminster": {"district_id": "westminster", "energy_weight": 0.10},
        "barnet": {"district_id": "barnet", "energy_weight": 0.05},
    }
    energy_rows = [
        _make_row(
            "energy",
            "westminster",
            300.0,
            avg_national_load_mw=30000.0,
            avg_london_total_mw=4050.0,
            avg_expected_load_mw=300.0,
        ),
        _make_row(
            "energy",
            "barnet",
            150.0,
            avg_national_load_mw=30000.0,
            avg_london_total_mw=4050.0,
            avg_expected_load_mw=150.0,
        ),
    ]
    streaming_app.update_city_domain_summary("energy", energy_rows, 2, districts_by_id)
    peers = streaming_app._build_spatial_peers(districts_by_id)
    assert peers["energy"] == [pytest.approx(1.0), pytest.approx(1.0)]


def test_tfl_disruption_freezes_iqr_window_across_sustained_delays() -> None:
    # Warmed-up healthy district must stay alerted across 12+ batches of sustained TfL disruption
    for _ in range(10):
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(
            ("haringey", "traffic"), 24.5, min_iqr=2.0, direction="low"
        )
    for _ in range(12):
        res_sustained = streaming_app.evaluate_statistical_anomaly(
            domain="traffic",
            district_id="haringey",
            avg_val=15.0,
            secondary={"district_disruptions": 2.0, "affected_roads": ["A10", "North Circular (A406)"]},
            district_meta={"free_flow_kmh": 35.0},
            spatial_peers={},
            is_injected=False,
        )
        assert res_sustained is not None
        assert res_sustained["severity"] == "critical"
        assert "A10, North Circular (A406) hattında" in res_sustained["message"]
    # Window must NOT have been polluted during active disruption
    assert all(v == 24.5 for v in streaming_app.WINDOW_HISTORY[("haringey", "traffic")])


def test_sustained_critical_and_guardrail_anomalies_never_auto_normalize() -> None:
    # Warm up all 4 domains with healthy baselines
    for _ in range(10):
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(("camden", "air_quality"), 35.0, min_iqr=6.0, direction="high")
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(("camden", "weather"), 14.0, min_iqr=1.5, direction="both")
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(("camden", "weather_wind"), 4.0, min_iqr=2.0, direction="high")
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(("camden", "energy"), 200.0, min_iqr=12.0, direction="both")
        streaming_app.STATISTICAL_DETECTOR.evaluate_iqr(("camden", "traffic"), 28.0, min_iqr=2.0, direction="low")

    # Feed 15 consecutive batches (~30s) of sustained real crises (is_injected=False, no TfL flag)
    for _ in range(15):
        aq = streaming_app.evaluate_statistical_anomaly(
            domain="air_quality",
            district_id="camden",
            avg_val=135.0,
            secondary={},
            district_meta={},
            spatial_peers={},
            is_injected=False,
        )
        assert aq is not None and aq["severity"] == "critical"

        wx = streaming_app.evaluate_statistical_anomaly(
            domain="weather",
            district_id="camden",
            avg_val=34.0,
            secondary={"wind_speed_ms": 4.0},
            district_meta={},
            spatial_peers={},
            is_injected=False,
        )
        assert wx is not None and wx["severity"] == "critical"

        en = streaming_app.evaluate_statistical_anomaly(
            domain="energy",
            district_id="camden",
            avg_val=310.0,
            secondary={"expected_load_mw": 200.0},
            district_meta={},
            spatial_peers={},
            is_injected=False,
        )
        assert en is not None and en["severity"] == "critical"

        tr = streaming_app.evaluate_statistical_anomaly(
            domain="traffic",
            district_id="camden",
            avg_val=11.0,
            secondary={"district_disruptions": 0.0},
            district_meta={"free_flow_kmh": 32.0},
            spatial_peers={},
            is_injected=False,
        )
        assert tr is not None and tr["severity"] == "critical"

    # Baselines must remain unpolluted
    assert all(v == 35.0 for v in streaming_app.WINDOW_HISTORY[("camden", "air_quality")])
    assert all(v == 14.0 for v in streaming_app.WINDOW_HISTORY[("camden", "weather")])
    assert all(v == 200.0 for v in streaming_app.WINDOW_HISTORY[("camden", "energy")])
    assert all(v == 28.0 for v in streaming_app.WINDOW_HISTORY[("camden", "traffic")])
