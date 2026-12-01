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


def test_temporal_ewma_mad_warmup_and_severity_grading() -> None:
    key = ("westminster", "traffic")
    # Warm up window (8 samples) without firing
    for val in [28.0, 28.2, 27.9, 28.1, 28.0, 27.8, 28.3, 28.0]:
        hit, _, _ = streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(key, val, min_floor=1.0)
        assert hit is False

    # Normal value should not trigger
    hit_ok, z_ok, base_val = streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(key, 28.2, min_floor=1.0)
    assert hit_ok is False
    assert abs(z_ok) < 1.0
    assert base_val is not None and 27.5 <= base_val <= 28.5

    # Sharp drop should trigger anomaly without polluting window history
    hit_spike, pct_spike, _ = streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(key, 8.0, warn_rel_diff=0.20)
    assert hit_spike is True
    assert pct_spike < -60.0
    assert 8.0 not in streaming_app.WINDOW_HISTORY[key]


def test_temporal_adapts_on_sustained_regime_shift_but_not_injected() -> None:
    key = ("hammersmith", "air_quality")
    for _ in range(10):
        streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(key, 40.0, warn_rel_diff=0.25)

    # Injected anomalies must never shift the baseline
    for _ in range(6):
        hit_inj, _, _ = streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(
            key, 110.0, is_injected=True, warn_rel_diff=0.25
        )
        assert hit_inj is True
    assert all(v == 40.0 for v in streaming_app.WINDOW_HISTORY[key])

    # Real sustained regime shift (40 -> 28 AQI, -30%) should adapt and stop spamming
    hits = [
        streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(key, 28.0, warn_rel_diff=0.25)[0]
        for _ in range(8)
    ]
    assert hits[0] is True
    assert hits[-1] is False
    assert 28.0 in streaming_app.WINDOW_HISTORY[key]


def test_district_baseline_ignores_spatial_peers_and_uses_district_average() -> None:
    # Cold start with empty district history must NOT trigger from London-wide peers alone
    peers = {"traffic": [0.85 + (i % 4) * 0.02 for i in range(20)]}
    res_cold = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="westminster",
        avg_val=10.0,
        secondary={"affected_roads": ["A40"]},
        district_meta={"free_flow_kmh": 32.0},
        spatial_peers=peers,
        is_injected=False,
    )
    assert res_cold is None

    # Once district history is warmed up around 25 km/h, drop to 10 km/h triggers against district baseline
    for _ in range(10):
        streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(
            ("westminster", "traffic"), 25.0, warn_rel_diff=0.20, warn_abs_diff=3.0, direction="low"
        )
    res = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="westminster",
        avg_val=10.0,
        secondary={"affected_roads": ["A40"]},
        district_meta={"free_flow_kmh": 32.0},
        spatial_peers=peers,
        is_injected=False,
    )
    assert res is not None
    assert res["is_anomaly"] is True
    assert res["severity"] == "critical"
    assert res["direction"] == "low"
    assert "İlçe Ortalaması" in res["method"]
    assert "Londra" not in res["method"]
    assert res["baseline_label"] == "İlçe Ortalaması"
    assert "ilçe ortalamasına kıyasla" in res["message"]


def test_traffic_percentage_thresholds_are_consistent() -> None:
    # Warm up district temporal baseline = 25.0 km/h
    for _ in range(10):
        streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(
            ("ealing", "traffic"), 25.0, warn_rel_diff=0.20, warn_abs_diff=3.0, direction="low"
        )
    peers = {"traffic": [25.0 / 32.0 for _ in range(20)]}

    # 16% slower (21.0 vs 25.0) -> Normal (no alert)
    res_small = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="ealing",
        avg_val=21.0,
        secondary={"affected_roads": ["North Circular (A406)"]},
        district_meta={"free_flow_kmh": 32.0},
        spatial_peers=peers,
        is_injected=True,
    )
    assert res_small is None

    # 25% slower (18.75 vs 25.0) -> Warning (Sarı)
    res_warn = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="ealing",
        avg_val=18.75,
        secondary={"affected_roads": ["North Circular (A406)"]},
        district_meta={"free_flow_kmh": 32.0},
        spatial_peers=peers,
        is_injected=True,
    )
    assert res_warn is not None
    assert res_warn["severity"] == "warning"

    # 40% slower (15.0 vs 25.0) -> Critical (Kırmızı)
    res_crit = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="ealing",
        avg_val=15.0,
        secondary={"affected_roads": ["North Circular (A406)"]},
        district_meta={"free_flow_kmh": 32.0},
        spatial_peers=peers,
        is_injected=True,
    )
    assert res_crit is not None
    assert res_crit["severity"] == "critical"
    assert res_crit["direction"] == "low"


def test_district_temporal_energy_detection() -> None:
    # Warm up energy for westminster around 220 MW
    for val in [218.0, 222.0, 220.0, 219.0, 221.0, 220.0, 218.5, 221.5]:
        streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(("westminster", "energy"), val, warn_rel_diff=0.15)

    peers = {"energy": [1.0 + (i % 3 - 1) * 0.02 for i in range(20)]}
    res = streaming_app.evaluate_statistical_anomaly(
        domain="energy",
        district_id="westminster",
        avg_val=310.0,
        secondary={"expected_load_mw": 220.0, "london_total_mw": 3100.0},
        district_meta={"energy_weight": 0.07},
        spatial_peers=peers,
        is_injected=False,
    )
    assert res is not None
    assert res["severity"] == "critical"
    assert res["direction"] == "high"
    assert "İlçe Ortalaması" in res["method"]
    assert res["baseline_label"] == "İlçe Ortalaması"

    # Normal load must NOT trigger
    res_ok = streaming_app.evaluate_statistical_anomaly(
        domain="energy",
        district_id="westminster",
        avg_val=223.0,
        secondary={"expected_load_mw": 220.0, "london_total_mw": 3100.0},
        district_meta={"energy_weight": 0.07},
        spatial_peers=peers,
        is_injected=False,
    )
    assert res_ok is None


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


def test_opposite_direction_signals_not_dual_confirmed_and_energy_peers_use_expected_mw() -> None:
    # Opposite directions (measured 30.0 is +50% above temporal 20.0, but -40% below spatial 50.0)
    # must NOT be labeled dual-confirmed ("İlçe + Londra").
    verdict = streaming_app.STATISTICAL_DETECTOR.combine_signals(
        measured_value=30.0,
        temporal_hit=True,
        temporal_baseline=20.0,
        spatial_hit=True,
        spatial_baseline=50.0,
        warn_rel_diff=0.20,
        crit_rel_diff=0.35,
    )
    assert verdict["is_anomaly"] is True
    assert "İlçe + Londra" not in verdict["method"]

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


def test_tfl_disruption_freezes_baseline_and_detects_sustained_or_cold_start_delays(monkeypatch: pytest.MonkeyPatch) -> None:
    # Fix diurnal factor to 0.70 so expected normal speed for free_flow=35 is 24.5 km/h
    monkeypatch.setattr(streaming_app, "london_diurnal_traffic_factor", lambda _now=None: 0.70)

    # 1. Cold start with active TfL disruption (A10, A12, A406 -> 13.6 km/h vs expected 24.5 km/h = -44.5%)
    res_cold = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="waltham_forest",
        avg_val=13.6,
        secondary={"district_disruptions": 3.0, "affected_roads": ["A10", "A12", "North Circular (A406)"]},
        district_meta={"free_flow_kmh": 35.0},
        spatial_peers={},
        is_injected=False,
    )
    assert res_cold is not None
    assert res_cold["is_anomaly"] is True
    assert res_cold["severity"] == "critical"
    assert res_cold["baseline_label"] == "Saatlik Normal Akış"
    assert res_cold["baseline_value"] == pytest.approx(24.5)
    assert "A10, A12 hattında" in res_cold["message"]
    assert "saatlik normal akışa kıyasla" in res_cold["message"]
    # Window must NOT have been polluted during active disruption
    assert len(streaming_app.WINDOW_HISTORY[("waltham_forest", "traffic")]) == 0

    # 2. Warmed-up healthy district must stay alerted across 12+ batches of sustained TfL disruption
    for _ in range(10):
        streaming_app.STATISTICAL_DETECTOR.evaluate_temporal(
            ("haringey", "traffic"), 24.5, warn_rel_diff=0.20, warn_abs_diff=3.0, direction="low"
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
    assert all(v == 24.5 for v in streaming_app.WINDOW_HISTORY[("haringey", "traffic")])

    # 3. Mild slowdown (<20% below expected speed) during TfL disruption must NOT spam false alerts
    res_mild = streaming_app.evaluate_statistical_anomaly(
        domain="traffic",
        district_id="hounslow",
        avg_val=21.5,  # -12.2% vs 24.5
        secondary={"district_disruptions": 1.0, "affected_roads": ["A4"]},
        district_meta={"free_flow_kmh": 35.0},
        spatial_peers={},
        is_injected=False,
    )
    assert res_mild is None
