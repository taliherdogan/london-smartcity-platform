from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "services" / "spark_processor"))

from anomaly_engine import AnomalyEngine  # noqa: E402


def _hit(
    district_id: str,
    domain: str,
    *,
    district_name: str | None = None,
    severity: str = "warning",
    value: float = 15.0,
    baseline: float = 30.0,
    direction: str = "low",
    z_score: float = -3.5,
    unit: str = "km/s",
    metric_label: str = "Ortalama Hız",
    injected: bool = False,
) -> dict[str, Any]:
    return {
        "district_id": district_id,
        "district_name": district_name or district_id.title(),
        "domain": domain,
        "metric_label": metric_label,
        "unit": unit,
        "severity": severity,
        "method": "Hibrit (Eşik + Z-Score)",
        "z_score": z_score,
        "value": value,
        "baseline_value": baseline,
        "baseline_label": "Normal Değer",
        "direction": direction,
        "threshold_label": "Test Eşiği",
        "message": f"{district_id} {domain} uyarısı ({value} {unit})",
        "injected": injected,
    }


def test_incident_lifecycle_open_update_escalate_and_autoresolve() -> None:
    engine = AnomalyEngine(storm_threshold=4, resolve_grace_batches=3)

    # Batch 1: Open warning incident
    r1 = engine.process_batch_hits(
        [_hit("westminster", "traffic", severity="warning", value=18.0)],
        {("westminster", "traffic")},
        "2026-11-29T10:00:00+00:00",
    )
    assert r1["opened_count"] == 1
    assert len(r1["changed_alerts"]) == 1
    inc = r1["feed_alerts"][0]
    assert inc["status"] == "active"
    assert inc["severity"] == "warning"
    assert inc["peak_value"] == 18.0
    assert inc["occurrence_count"] == 1
    alert_id = inc["alert_id"]

    # Batch 2: Continues and escalates to critical with a more extreme low peak
    r2 = engine.process_batch_hits(
        [_hit("westminster", "traffic", severity="critical", value=9.2, z_score=-5.1)],
        {("westminster", "traffic")},
        "2026-11-29T10:00:10+00:00",
    )
    assert r2["opened_count"] == 0
    assert len(r2["changed_alerts"]) == 1
    inc2 = r2["feed_alerts"][0]
    assert inc2["alert_id"] == alert_id
    assert inc2["status"] == "active"
    assert inc2["severity"] == "critical"
    assert inc2["peak_value"] == 9.2
    assert inc2["duration_sec"] == 10
    assert inc2["occurrence_count"] == 2

    # Batches 3-4: 2 normal batches -> still active (hysteresis prevents flapping)
    for sec in (12, 14):
        rn = engine.process_batch_hits(
            [],
            {("westminster", "traffic")},
            f"2026-11-29T10:00:{sec:02d}+00:00",
        )
        assert rn["alert_summary"]["active_total"] == 1

    # Batch 5: 3rd consecutive normal batch -> auto-resolved
    r_res = engine.process_batch_hits(
        [],
        {("westminster", "traffic")},
        "2026-11-29T10:00:16+00:00",
    )
    assert r_res["alert_summary"]["active_total"] == 0
    assert r_res["alert_summary"]["resolved_recent"] == 1
    resolved = r_res["changed_alerts"][0]
    assert resolved["alert_id"] == alert_id
    assert resolved["status"] == "resolved"
    assert resolved["resolved_at"] == "2026-11-29T10:00:16+00:00"
    assert resolved["duration_sec"] == 16
    assert resolved["peak_value"] == 9.2


def test_multi_district_alerts_kept_individual() -> None:
    engine = AnomalyEngine(storm_threshold=4, resolve_grace_batches=2)
    districts = ["westminster", "camden", "hackney", "lambeth", "newham"]
    hits = [
        _hit(
            d,
            "weather",
            severity="critical" if d == "westminster" else "warning",
            value=74.0 if d == "westminster" else 52.0,
            baseline=21.6,
            direction="high",
            z_score=5.4 if d == "westminster" else 3.8,
            unit="km/s",
            metric_label="Rüzgar Hızı",
        )
        for d in districts
    ]
    observed = {(d, "weather") for d in districts}

    res = engine.process_batch_hits(hits, observed, "2026-11-29T11:00:00+00:00")
    assert res["opened_count"] == 5
    assert res["alert_summary"]["active_total"] == 5
    assert res["alert_summary"]["active_grouped"] == 0
    assert all(not al["is_grouped"] for al in res["feed_alerts"])
    assert res["feed_alerts"][0]["district_id"] == "westminster"
    assert res["feed_alerts"][0]["severity"] == "critical"


def test_cross_domain_composite_correlations() -> None:
    engine = AnomalyEngine(storm_threshold=4, resolve_grace_batches=2)

    # Weather + Traffic simultaneously in Camden -> composite weather_traffic
    hits = [
        _hit("camden", "weather", value=68.0, baseline=21.6, direction="high", unit="km/s", metric_label="Rüzgar Hızı", severity="critical"),
        _hit("camden", "traffic", value=10.5, baseline=28.0, direction="low", unit="km/s", metric_label="Ortalama Hız", severity="critical"),
    ]
    res = engine.process_batch_hits(
        hits,
        {("camden", "weather"), ("camden", "traffic")},
        "2026-11-29T12:00:00+00:00",
    )
    composites = [al for al in res["feed_alerts"] if al["domain"] == "composite"]
    assert len(composites) == 1
    comp = composites[0]
    assert comp["correlation_rule"] == "weather_traffic"
    assert set(comp["related_domains"]) == {"weather", "traffic"}
    assert comp["severity"] == "critical"
    assert res["alert_summary"]["active_composite"] == 1


def test_export_and_restore_state_preserves_active_incidents() -> None:
    engine = AnomalyEngine(storm_threshold=4, resolve_grace_batches=3)
    engine.process_batch_hits(
        [_hit("greenwich", "energy", value=240.0, baseline=150.0, direction="high", unit="MW", metric_label="Enerji Yükü")],
        {("greenwich", "energy")},
        "2026-11-29T13:00:00+00:00",
    )
    snapshot = engine.export_state()

    restored = AnomalyEngine(storm_threshold=4, resolve_grace_batches=3)
    restored.restore_state(saved_state=snapshot)
    assert len(restored.active_incidents) == 1

    # Next batch continues the same incident seamlessly without reopening a duplicate
    r2 = restored.process_batch_hits(
        [_hit("greenwich", "energy", value=265.0, baseline=150.0, direction="high", unit="MW", metric_label="Enerji Yükü")],
        {("greenwich", "energy")},
        "2026-11-29T13:00:06+00:00",
    )
    assert r2["opened_count"] == 0
    inc = r2["feed_alerts"][0]
    assert inc["occurrence_count"] == 2
    assert inc["peak_value"] == 265.0
    assert inc["duration_sec"] == 6


def test_severity_deescalates_when_condition_improves() -> None:
    engine = AnomalyEngine(deescalate_batches=3)
    key = {('westminster', 'traffic')}
    engine.process_batch_hits([_hit('westminster', 'traffic', severity='critical', value=9.2, z_score=-5.1)], key, '2026-11-29T10:00:00+00:00')
    for i in range(1, 3):
        r = engine.process_batch_hits([_hit('westminster', 'traffic', severity='warning', value=14.0, z_score=-3.5)], key, f'2026-11-29T10:00:{i:02d}+00:00')
        assert r['feed_alerts'][0]['severity'] == 'critical'
    r = engine.process_batch_hits([_hit('westminster', 'traffic', severity='warning', value=14.0, z_score=-3.5)], key, '2026-11-29T10:00:03+00:00')
    inc = r['feed_alerts'][0]
    assert inc['severity'] == 'warning'
    assert inc['peak_value'] == 9.2


def test_feed_limit_active_plus_resolved_equals_30() -> None:
    engine = AnomalyEngine(resolve_grace_batches=1)
    # Create and resolve 25 incidents
    for i in range(25):
        did = f"d{i:02d}"
        engine.process_batch_hits(
            [_hit(did, "traffic", value=12.0)],
            {(did, "traffic")},
            f"2026-11-29T10:{i:02d}:00+00:00",
        )
        engine.process_batch_hits(
            [],
            {(did, "traffic")},
            f"2026-11-29T10:{i:02d}:10+00:00",
        )
    # Now open 10 active incidents simultaneously
    active_hits = [_hit(f"active_{i:02d}", "energy", value=300.0, direction="high") for i in range(10)]
    obs = {(f"active_{i:02d}", "energy") for i in range(10)}
    res = engine.process_batch_hits(active_hits, obs, "2026-11-29T11:00:00+00:00")
    assert len(res["feed_alerts"]) == 30
    assert res["alert_summary"]["active_total"] == 10
    assert res["alert_summary"]["resolved_recent"] == 20
    assert res["alert_summary"]["active_total"] + res["alert_summary"]["resolved_recent"] == 30


def test_most_recently_resolved_is_always_first_in_resolved_list() -> None:
    engine = AnomalyEngine(resolve_grace_batches=1)

    # Incident A starts earlier (10:00:00)
    engine.process_batch_hits(
        [_hit("westminster", "traffic", value=12.0)],
        {("westminster", "traffic")},
        "2026-11-29T10:00:00+00:00",
    )
    # Incident B starts later (10:00:10) while A continues
    engine.process_batch_hits(
        [_hit("westminster", "traffic", value=11.0), _hit("camden", "traffic", value=13.0)],
        {("westminster", "traffic"), ("camden", "traffic")},
        "2026-11-29T10:00:10+00:00",
    )
    # Incident B resolves first (10:00:20), A still active
    r_b = engine.process_batch_hits(
        [_hit("westminster", "traffic", value=11.5)],
        {("westminster", "traffic"), ("camden", "traffic")},
        "2026-11-29T10:00:20+00:00",
    )
    resolved_after_b = [a for a in r_b["feed_alerts"] if a["status"] == "resolved"]
    assert [a["district_id"] for a in resolved_after_b] == ["camden"]

    # Incident A resolves later (10:00:30) -> must appear BEFORE B in resolved list
    r_a = engine.process_batch_hits(
        [],
        {("westminster", "traffic"), ("camden", "traffic")},
        "2026-11-29T10:00:30+00:00",
    )
    resolved_after_a = [a for a in r_a["feed_alerts"] if a["status"] == "resolved"]
    assert [a["district_id"] for a in resolved_after_a] == ["westminster", "camden"]


def test_restore_state_orders_resolved_history_newest_resolved_first() -> None:
    engine = AnomalyEngine()
    engine.restore_state(
        recent_alerts=[
            {
                "alert_id": "old-res",
                "status": "resolved",
                "district_id": "camden",
                "domain": "traffic",
                "started_at": "2026-11-29T10:05:00+00:00",
                "resolved_at": "2026-11-29T10:06:00+00:00",
                "timestamp": "2026-11-29T10:05:00+00:00",
            },
            {
                "alert_id": "new-res",
                "status": "resolved",
                "district_id": "westminster",
                "domain": "traffic",
                "started_at": "2026-11-29T10:00:00+00:00",
                "resolved_at": "2026-11-29T10:10:00+00:00",
                "timestamp": "2026-11-29T10:00:00+00:00",
            },
        ]
    )
    assert [a["alert_id"] for a in engine.resolved_history] == ["new-res", "old-res"]


def test_weather_metric_switch_updates_unit_and_resets_peak() -> None:
    engine = AnomalyEngine(resolve_grace_batches=2)
    engine.process_batch_hits(
        [_hit("westminster", "weather", value=32.5, baseline=12.0, direction="high", unit="°C", metric_label="Sıcaklık", z_score=4.5)],
        {("westminster", "weather")},
        "2026-11-29T10:00:00+00:00",
    )
    r2 = engine.process_batch_hits(
        [_hit("westminster", "weather", value=78.0, baseline=18.0, direction="high", unit="km/s", metric_label="Rüzgar Hızı", z_score=5.2)],
        {("westminster", "weather")},
        "2026-11-29T10:00:06+00:00",
    )
    inc = r2["feed_alerts"][0]
    assert inc["metric_label"] == "Rüzgar Hızı"
    assert inc["unit"] == "km/s"
    assert inc["baseline_value"] == 18.0
    assert inc["peak_value"] == 78.0


def test_alert_summary_counts_all_active_beyond_feed_limit_and_direction_guards_composites() -> None:
    engine = AnomalyEngine(feed_limit=30, resolve_grace_batches=2)
    hits = [_hit(f"d{i:02d}", "energy", value=320.0, direction="high", severity="warning") for i in range(35)]
    obs = {(f"d{i:02d}", "energy") for i in range(35)}
    res = engine.process_batch_hits(hits, obs, "2026-11-29T12:00:00+00:00")
    assert len(res["feed_alerts"]) == 30
    assert res["alert_summary"]["active_total"] == 35
    assert res["alert_summary"]["active_warning"] == 35

    # Composite weather_traffic must NOT trigger when traffic is abnormally FAST (direction="high")
    engine2 = AnomalyEngine(resolve_grace_batches=2)
    res2 = engine2.process_batch_hits(
        [
            _hit("camden", "weather", value=68.0, direction="high", unit="km/s", metric_label="Rüzgar Hızı"),
            _hit("camden", "traffic", value=45.0, direction="high", unit="km/s", metric_label="Ortalama Hız"),
        ],
        {("camden", "weather"), ("camden", "traffic")},
        "2026-11-29T12:05:00+00:00",
    )
    assert not any(a["domain"] == "composite" for a in res2["feed_alerts"])


