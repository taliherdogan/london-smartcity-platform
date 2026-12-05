"""Stateful Real-Time Anomaly Engine for Greater London Smart City Streaming.

Capabilities:
1. Incident Lifecycle Management:
   - Tracks active anomalies per (district, domain), city-wide group, or composite rule.
   - Updates duration, peak value, peak Z-score, occurrence count, and severity escalation
     in place instead of spamming duplicate alert cards.
   - Auto-resolves incidents after N consecutive normal batches (hysteresis) or staleness.
2. Alert Storm Aggregation (City-Wide Grouping):
   - When >= STORM_THRESHOLD_DISTRICTS boroughs trigger simultaneously in the same domain,
     consolidates them into a single "Londra Geneli" grouped incident so alert storms never
     flood the feed or get dropped.
3. Cross-Domain Composite Correlation:
   - Detects simultaneous multi-domain degradation within the same borough:
     * weather + traffic -> Weather-Induced Traffic Disruption
     * traffic + air_quality -> Traffic-Driven Air Pollution Surge
     * weather + energy -> Weather-Driven Grid Load Spike
     * 3+ domains -> Multi-Infrastructure Stress
"""

from __future__ import annotations

import os
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any

SEVERITY_ORDER: dict[str, int] = {"normal": 0, "info": 0, "warning": 1, "critical": 2}
DOMAIN_LABELS_TR: dict[str, str] = {
    "traffic": "Trafik",
    "weather": "Hava Durumu",
    "air_quality": "Hava Kalitesi",
    "energy": "Enerji",
    "composite": "Bileşik Olay",
}

DEFAULT_STORM_THRESHOLD = max(2, int(os.getenv("ANOMALY_STORM_THRESHOLD", "4")))
DEFAULT_CONFIRM_BATCHES = max(1, int(os.getenv("ANOMALY_CONFIRM_BATCHES", "2")))
DEFAULT_RESOLVE_GRACE_BATCHES = max(1, int(os.getenv("ANOMALY_RESOLVE_GRACE_BATCHES", "3")))
DEFAULT_DEESCALATE_BATCHES = max(1, int(os.getenv("ANOMALY_DEESCALATE_BATCHES", "3")))
DEFAULT_STALE_TIMEOUT_SEC = float(os.getenv("ANOMALY_STALE_TIMEOUT_SEC", "180.0"))
MAX_ACTIVE_INCIDENTS = 160
MAX_RESOLVED_HISTORY = 30
FEED_LIMIT = 30


def _parse_iso_epoch(ts_iso: str) -> float:
    cleaned = ts_iso.strip()
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(cleaned)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return datetime.now(timezone.utc).timestamp()


def _resolved_sort_epoch(al: dict[str, Any]) -> float:
    raw = str(al.get("resolved_at") or al.get("last_seen_at") or al.get("timestamp") or "").strip()
    if not raw:
        return 0.0
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except Exception:
        return 0.0


def _is_more_extreme(new_val: float, current_peak: float, direction: str) -> bool:
    if direction == "low":
        return new_val < current_peak
    return new_val > current_peak


def _public_incident(inc: dict[str, Any]) -> dict[str, Any]:
    """Return a clean JSON-serializable copy without internal tracking fields."""
    return {k: v for k, v in inc.items() if not k.startswith("_")}


class AnomalyEngine:
    """Bounded, stateful incident manager for Spark micro-batch anomaly hits."""

    def __init__(
        self,
        *,
        storm_threshold: int = DEFAULT_STORM_THRESHOLD,
        confirm_batches: int = DEFAULT_CONFIRM_BATCHES,
        resolve_grace_batches: int = DEFAULT_RESOLVE_GRACE_BATCHES,
        stale_timeout_sec: float = DEFAULT_STALE_TIMEOUT_SEC,
        feed_limit: int = FEED_LIMIT,
        resolved_feed_limit: int = MAX_RESOLVED_HISTORY,
        deescalate_batches: int = DEFAULT_DEESCALATE_BATCHES,
    ) -> None:
        self.deescalate_batches = max(1, deescalate_batches)
        self.storm_threshold = max(2, storm_threshold)
        self.confirm_batches = max(1, confirm_batches)
        self.resolve_grace_batches = max(1, resolve_grace_batches)
        self.stale_timeout_sec = max(15.0, stale_timeout_sec)
        self.feed_limit = max(5, feed_limit)
        self.resolved_feed_limit = max(5, resolved_feed_limit)

        self.active_incidents: dict[str, dict[str, Any]] = {}
        self.resolved_history: deque[dict[str, Any]] = deque(maxlen=MAX_RESOLVED_HISTORY)
        self._pending_hits: dict[tuple[str, str], dict[str, Any]] = {}
        self._active_test_id: str | None = None
        self._active_test_started_epoch: float | None = None

    def reset(self) -> None:
        self.active_incidents.clear()
        self.resolved_history.clear()
        self._pending_hits.clear()
        self._active_test_id = None
        self._active_test_started_epoch = None

    def _sort_resolved_history(self) -> None:
        """Keep resolved incidents ordered newest-resolved-first (stable on ties)."""
        if not self.resolved_history:
            return
        ordered = sorted(self.resolved_history, key=_resolved_sort_epoch, reverse=True)
        deduped: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        for item in ordered:
            aid = str(item.get("alert_id") or "")
            if aid and aid in seen_ids:
                continue
            if aid:
                seen_ids.add(aid)
            deduped.append(item)
            if len(deduped) >= MAX_RESOLVED_HISTORY:
                break
        self.resolved_history = deque(deduped, maxlen=MAX_RESOLVED_HISTORY)

    def export_state(self) -> dict[str, Any]:
        """Export bounded state for Redis / MSSQL persistence across restarts."""
        return {
            "active_incidents": {
                key: dict(val) for key, val in list(self.active_incidents.items())[:MAX_ACTIVE_INCIDENTS]
            },
            "resolved_history": list(self.resolved_history)[:MAX_RESOLVED_HISTORY],
        }

    def restore_state(
        self,
        saved_state: dict[str, Any] | None = None,
        recent_alerts: list[dict[str, Any]] | None = None,
    ) -> None:
        """Restore active & resolved incidents from saved snapshot or MSSQL recent alerts."""
        if isinstance(saved_state, dict):
            saved_active = saved_state.get("active_incidents")
            if isinstance(saved_active, dict):
                for key, inc in list(saved_active.items())[:MAX_ACTIVE_INCIDENTS]:
                    if isinstance(inc, dict) and inc.get("alert_id"):
                        if inc.get("is_grouped") or inc.get("district_id") == "london_wide":
                            continue
                        restored = dict(inc)
                        if restored.get("severity") not in ("warning", "critical"):
                            restored["severity"] = "warning"
                        restored.setdefault("status", "active")
                        restored.setdefault("_normal_streak", 0)
                        restored.setdefault("_started_epoch", _parse_iso_epoch(str(restored.get("started_at") or restored.get("timestamp") or "")))
                        restored.setdefault("_last_seen_epoch", _parse_iso_epoch(str(restored.get("last_seen_at") or restored.get("timestamp") or "")))
                        self.active_incidents[str(key)] = restored

            saved_resolved = saved_state.get("resolved_history")
            if isinstance(saved_resolved, list):
                for inc in saved_resolved[:MAX_RESOLVED_HISTORY]:
                    if isinstance(inc, dict) and inc.get("alert_id"):
                        if inc.get("is_grouped") or inc.get("district_id") == "london_wide":
                            continue
                        item_res = _public_incident(inc)
                        if item_res.get("severity") not in ("warning", "critical"):
                            item_res["severity"] = "warning"
                        self.resolved_history.append(item_res)

        if not self.active_incidents and not self.resolved_history and recent_alerts:
            for al in recent_alerts[:MAX_RESOLVED_HISTORY]:
                if not isinstance(al, dict) or not al.get("alert_id"):
                    continue
                if al.get("is_grouped") or al.get("district_id") == "london_wide":
                    continue
                item = _public_incident(al)
                if item.get("severity") not in ("warning", "critical"):
                    item["severity"] = "warning"
                item.setdefault("status", "resolved")
                item.setdefault("started_at", item.get("timestamp"))
                item.setdefault("last_seen_at", item.get("timestamp"))
                item.setdefault("duration_sec", 0)
                item.setdefault("peak_value", item.get("value"))
                item.setdefault("occurrence_count", 1)
                item.setdefault("is_grouped", False)
                item.setdefault("affected_count", 1)
                item.setdefault("related_domains", [])
                item.setdefault("affected_districts", [])
                if item["status"] == "active":
                    key = self._key_from_alert(item)
                    if len(self.active_incidents) < MAX_ACTIVE_INCIDENTS:
                        item["_normal_streak"] = 0
                        item["_started_epoch"] = _parse_iso_epoch(str(item["started_at"]))
                        item["_last_seen_epoch"] = _parse_iso_epoch(str(item["last_seen_at"]))
                        self.active_incidents[key] = item
                else:
                    self.resolved_history.append(item)

        self._sort_resolved_history()

    @staticmethod
    def _key_from_alert(al: dict[str, Any]) -> str:
        if al.get("is_grouped"):
            return f"london_wide|{al.get('domain', 'unknown')}"
        if al.get("domain") == "composite":
            rule = al.get("correlation_rule")
            if not rule:
                rel = set(str(x) for x in (al.get("related_domains") or []))
                if len(rel) >= 3:
                    rule = "multi_domain_stress"
                elif rel == {"weather", "traffic"}:
                    rule = "weather_traffic"
                elif rel == {"traffic", "air_quality"}:
                    rule = "traffic_air_quality"
                elif rel == {"weather", "energy"}:
                    rule = "weather_energy"
                elif rel == {"weather", "air_quality"}:
                    rule = "weather_air_quality"
                elif rel == {"traffic", "energy"}:
                    rule = "traffic_energy"
                elif rel == {"air_quality", "energy"}:
                    rule = "air_quality_energy"
                else:
                    rule = "composite"
            return f"{al.get('district_id', 'unknown')}|composite:{rule}"
        return f"{al.get('district_id', 'unknown')}|{al.get('domain', 'unknown')}"

    def _build_grouped_candidate(self, domain: str, hits: list[dict[str, Any]]) -> dict[str, Any]:
        """Aggregate >= storm_threshold borough hits in the same domain into one city-wide incident."""
        def _rank(h: dict[str, Any]) -> tuple[int, float]:
            return (SEVERITY_ORDER.get(str(h.get("severity", "warning")), 1), abs(float(h.get("z_score") or 0.0)))

        rep = max(hits, key=_rank)
        seen_names: list[str] = []
        seen_ids: set[str] = set()
        for h in sorted(hits, key=_rank, reverse=True):
            did = str(h["district_id"])
            if did not in seen_ids:
                seen_ids.add(did)
                seen_names.append(str(h["district_name"]))

        count = len(seen_names)
        dom_label = DOMAIN_LABELS_TR.get(domain, domain)
        unit = str(rep.get("unit") or "")
        val = rep.get("value")
        val_str = f"{val:.0f}" if domain in ("air_quality", "energy") and isinstance(val, (int, float)) else f"{val}"
        preview = ", ".join(seen_names[:3])
        extra = f" +{count - 3} bölge" if count > 3 else ""

        methods = {str(h.get("method") or "") for h in hits if h.get("method")}
        if len(methods) > 1 or any("Mekansal" in m for m in methods):
            method = "Şehir Geneli Kümeleme (Adaptif İstatistik)"
        else:
            base_m = next(iter(methods), "Adaptif İstatistik")
            method = f"Şehir Geneli Kümeleme ({base_m})"

        return {
            "district_id": "london_wide",
            "district_name": f"Londra Geneli ({count} Bölge)",
            "domain": domain,
            "metric_label": rep.get("metric_label") or dom_label,
            "unit": unit,
            "severity": str(rep.get("severity") if rep.get("severity") in ("warning", "critical") else "warning"),
            "method": method,
            "z_score": round(float(rep.get("z_score") or 0.0), 2),
            "value": rep.get("value"),
            "baseline_value": rep.get("baseline_value"),
            "baseline_label": rep.get("baseline_label") or "Normal Değer",
            "direction": rep.get("direction") or "high",
            "threshold_label": f"Eşzamanlı {count} bölgede sınır aşımı",
            "message": (
                f"Londra genelinde {count} bölgede {dom_label.lower()} anomalisi "
                f"({preview}{extra} — En belirgin: {rep['district_name']}, {val_str} {unit})"
            ),
            "injected": any(bool(h.get("injected")) for h in hits),
            "is_grouped": True,
            "affected_count": count,
            "affected_districts": seen_names,
            "related_domains": [domain],
            "correlation_rule": None,
        }

    def _build_composite_candidates(
        self,
        raw_hits: list[dict[str, Any]],
    ) -> dict[str, dict[str, Any]]:
        """Detect cross-domain correlated anomalies within the same district."""
        # Collect active + current-batch single-domain signals per district
        per_district: dict[str, dict[str, dict[str, Any]]] = {}

        for key, inc in self.active_incidents.items():
            if inc.get("is_grouped") or inc.get("domain") == "composite":
                continue
            did = str(inc["district_id"])
            dom = str(inc["domain"])
            per_district.setdefault(did, {})[dom] = inc

        hit_districts: set[str] = set()
        for h in raw_hits:
            did = str(h["district_id"])
            dom = str(h["domain"])
            hit_districts.add(did)
            per_district.setdefault(did, {})[dom] = h

        composites: dict[str, dict[str, Any]] = {}
        for did, dom_map in per_district.items():
            if did not in hit_districts or len(dom_map) < 2:
                continue
            sample = next(iter(dom_map.values()))
            dname = str(sample["district_name"])
            doms = set(dom_map.keys())
            injected = any(bool(x.get("injected")) for x in dom_map.values())

            def _max_sev(keys: list[str]) -> str:
                return max(
                    (str(dom_map[k].get("severity", "warning")) for k in keys if k in dom_map),
                    key=lambda s: SEVERITY_ORDER.get(s, 0),
                    default="warning",
                )

            def _max_z(keys: list[str]) -> float:
                zs = [float(dom_map[k].get("z_score") or 0.0) for k in keys if k in dom_map]
                return round(max(zs, key=abs), 2) if zs else 0.0

            def _build_domain_metrics(keys: list[str]) -> list[dict[str, Any]]:
                items: list[dict[str, Any]] = []
                for k in keys:
                    sig = dom_map.get(k)
                    if not sig:
                        continue
                    items.append(
                        {
                            "domain": k,
                            "metric_label": sig.get("metric_label") or DOMAIN_LABELS_TR.get(k, k),
                            "severity": str(sig.get("severity") if sig.get("severity") in ("warning", "critical") else "warning"),
                            "value": sig.get("value"),
                            "baseline_value": sig.get("baseline_value"),
                            "baseline_label": sig.get("baseline_label") or "Normal Değer",
                            "unit": sig.get("unit") or "",
                            "direction": sig.get("direction") or "high",
                            "z_score": round(float(sig.get("z_score") or 0.0), 2),
                        }
                    )
                return items

            def _weather_phrase(w_sig: dict[str, Any]) -> str:
                m_lbl = str(w_sig.get("metric_label") or "")
                u_lbl = str(w_sig.get("unit") or "")
                w_dir = str(w_sig.get("direction") or "high")
                if m_lbl == "Rüzgar Hızı" or u_lbl in ("km/s", "m/s"):
                    return "kuvvetli rüzgarla"
                if w_dir == "low":
                    return "ani soğuma ile"
                return "ani sıcaklık artışıyla"

            def _weather_noun(w_sig: dict[str, Any]) -> str:
                m_lbl = str(w_sig.get("metric_label") or "")
                u_lbl = str(w_sig.get("unit") or "")
                w_dir = str(w_sig.get("direction") or "high")
                if m_lbl == "Rüzgar Hızı" or u_lbl in ("km/s", "m/s"):
                    return "kuvvetli rüzgar"
                if w_dir == "low":
                    return "ani soğuma"
                return "ani sıcaklık artışı"

            def _multi_domain_message(keys: list[str], roads: list[str]) -> str:
                priority = ("traffic", "air_quality", "weather", "energy")
                ordered_keys = [k for k in priority if k in keys] + [k for k in keys if k not in priority]
                parts: list[str] = []
                for k in ordered_keys:
                    sig = dom_map.get(k) or {}
                    if k == "traffic":
                        parts.append("trafik yavaşlaması" if sig.get("direction", "low") == "low" else "trafik hızı artışı")
                    elif k == "air_quality":
                        parts.append("hava kirliliği artışı")
                    elif k == "weather":
                        parts.append(_weather_noun(sig))
                    elif k == "energy":
                        e_dir = str(sig.get("direction") or "high")
                        parts.append("şebeke yükü artışı" if e_dir == "high" else "şebeke yükü düşüşü")
                    else:
                        parts.append(DOMAIN_LABELS_TR.get(k, k).lower())

                joined = f"{', '.join(parts[:-1])} ve {parts[-1]}" if len(parts) >= 2 else parts[0]
                if roads and "traffic" in ordered_keys:
                    return f"{dname} ({', '.join(roads[:2])}) bölgesinde {joined} eşzamanlı görülüyor"
                return f"{dname} bölgesinde {joined} eşzamanlı görülüyor"

            if len(doms) >= 3:
                ordered = sorted(doms)
                t_roads = list(dom_map["traffic"].get("affected_roads") or []) if "traffic" in dom_map else []
                composites[f"{did}|composite:multi_domain_stress"] = {
                    "district_id": did,
                    "district_name": dname,
                    "domain": "composite",
                    "metric_label": "Çoklu Altyapı Baskısı",
                    "unit": "alan",
                    "severity": _max_sev(ordered),
                    "method": "Çapraz-Alan Korelasyon",
                    "z_score": _max_z(ordered),
                    "value": float(len(ordered)),
                    "baseline_value": 1.0,
                    "baseline_label": "Normal Aktif Alan",
                    "direction": "high",
                    "threshold_label": f"Eşzamanlı {len(ordered)} alanda anomali",
                    "message": _multi_domain_message(ordered, t_roads),
                    "injected": injected,
                    "is_grouped": False,
                    "affected_count": 1,
                    "affected_districts": [dname],
                    "affected_roads": t_roads,
                    "related_domains": ordered,
                    "domain_metrics": _build_domain_metrics(ordered),
                    "correlation_rule": "multi_domain_stress",
                }
                continue

            if "weather" in doms and "traffic" in doms and dom_map["traffic"].get("direction") == "low":
                w = dom_map["weather"]
                t = dom_map["traffic"]
                t_roads = list(t.get("affected_roads") or [])
                w_phrase = _weather_phrase(w)
                if t_roads:
                    wt_msg = f"{dname} ({', '.join(t_roads[:2])}) bölgesinde {w_phrase} eşzamanlı trafik yavaşlaması"
                else:
                    wt_msg = f"{dname} bölgesinde {w_phrase} eşzamanlı trafik yavaşlaması"
                sev = _max_sev(["weather", "traffic"])
                composites[f"{did}|composite:weather_traffic"] = {
                    "district_id": did,
                    "district_name": dname,
                    "domain": "composite",
                    "metric_label": "Hava + Trafik Korelasyonu",
                    "unit": str(t.get("unit") or "km/s"),
                    "severity": sev,
                    "method": "Çapraz-Alan Korelasyon",
                    "z_score": _max_z(["weather", "traffic"]),
                    "value": t.get("value"),
                    "baseline_value": t.get("baseline_value"),
                    "baseline_label": t.get("baseline_label") or "Normal Trafik Hızı",
                    "direction": "low",
                    "threshold_label": "Hava Durumu + Trafik eşzamanlı sapma",
                    "message": wt_msg,
                    "injected": injected,
                    "is_grouped": False,
                    "affected_count": 1,
                    "affected_districts": [dname],
                    "affected_roads": t_roads,
                    "related_domains": ["weather", "traffic"],
                    "domain_metrics": _build_domain_metrics(["traffic", "weather"]),
                    "correlation_rule": "weather_traffic",
                }

            if (
                "traffic" in doms
                and "air_quality" in doms
                and dom_map["traffic"].get("direction") == "low"
                and dom_map["air_quality"].get("direction") == "high"
            ):
                t = dom_map["traffic"]
                aq = dom_map["air_quality"]
                t_roads = list(t.get("affected_roads") or [])
                if t_roads:
                    taq_msg = f"{dname} ({', '.join(t_roads[:2])}) bölgesinde trafik yoğunluğu ile eşzamanlı hava kirliliği artışı"
                else:
                    taq_msg = f"{dname} bölgesinde trafik yoğunluğu ile eşzamanlı hava kirliliği artışı"
                sev = _max_sev(["traffic", "air_quality"])
                composites[f"{did}|composite:traffic_air_quality"] = {
                    "district_id": did,
                    "district_name": dname,
                    "domain": "composite",
                    "metric_label": "Trafik + Hava Kalitesi",
                    "unit": str(aq.get("unit") or "puan"),
                    "severity": sev,
                    "method": "Çapraz-Alan Korelasyon",
                    "z_score": _max_z(["traffic", "air_quality"]),
                    "value": aq.get("value"),
                    "baseline_value": aq.get("baseline_value"),
                    "baseline_label": aq.get("baseline_label") or "Normal Hava Kalitesi",
                    "direction": "high",
                    "threshold_label": "Yoğun Trafik + Yüksek Hava Kirliliği",
                    "message": taq_msg,
                    "injected": injected,
                    "is_grouped": False,
                    "affected_count": 1,
                    "affected_districts": [dname],
                    "affected_roads": t_roads,
                    "related_domains": ["traffic", "air_quality"],
                    "domain_metrics": _build_domain_metrics(["traffic", "air_quality"]),
                    "correlation_rule": "traffic_air_quality",
                }

            if "weather" in doms and "energy" in doms:
                w = dom_map["weather"]
                e = dom_map["energy"]
                w_phrase = _weather_phrase(w)
                e_dir = str(e.get("direction") or "high")
                e_noun = "şebeke yükü artışı" if e_dir == "high" else "şebeke yükü düşüşü"
                we_msg = f"{dname} bölgesinde {w_phrase} eşzamanlı {e_noun}"
                sev = _max_sev(["weather", "energy"])
                composites[f"{did}|composite:weather_energy"] = {
                    "district_id": did,
                    "district_name": dname,
                    "domain": "composite",
                    "metric_label": "Hava + Enerji Yükü",
                    "unit": str(e.get("unit") or "MW"),
                    "severity": sev,
                    "method": "Çapraz-Alan Korelasyon",
                    "z_score": _max_z(["weather", "energy"]),
                    "value": e.get("value"),
                    "baseline_value": e.get("baseline_value"),
                    "baseline_label": e.get("baseline_label") or "Normal Enerji Yükü",
                    "direction": e_dir,
                    "threshold_label": "Hava Durumu + Enerji eşzamanlı sapma",
                    "message": we_msg,
                    "injected": injected,
                    "is_grouped": False,
                    "affected_count": 1,
                    "affected_districts": [dname],
                    "related_domains": ["weather", "energy"],
                    "domain_metrics": _build_domain_metrics(["weather", "energy"]),
                    "correlation_rule": "weather_energy",
                }

            if (
                "weather" in doms
                and "air_quality" in doms
                and dom_map["air_quality"].get("direction") == "high"
            ):
                w = dom_map["weather"]
                aq = dom_map["air_quality"]
                w_phrase = _weather_phrase(w)
                waq_msg = f"{dname} bölgesinde {w_phrase} eşzamanlı hava kirliliği artışı"
                sev = _max_sev(["weather", "air_quality"])
                composites[f"{did}|composite:weather_air_quality"] = {
                    "district_id": did,
                    "district_name": dname,
                    "domain": "composite",
                    "metric_label": "Hava + Hava Kalitesi",
                    "unit": str(aq.get("unit") or "puan"),
                    "severity": sev,
                    "method": "Çapraz-Alan Korelasyon",
                    "z_score": _max_z(["weather", "air_quality"]),
                    "value": aq.get("value"),
                    "baseline_value": aq.get("baseline_value"),
                    "baseline_label": aq.get("baseline_label") or "Normal Hava Kalitesi",
                    "direction": "high",
                    "threshold_label": "Hava Durumu + Hava Kalitesi eşzamanlı sapma",
                    "message": waq_msg,
                    "injected": injected,
                    "is_grouped": False,
                    "affected_count": 1,
                    "affected_districts": [dname],
                    "related_domains": ["weather", "air_quality"],
                    "domain_metrics": _build_domain_metrics(["weather", "air_quality"]),
                    "correlation_rule": "weather_air_quality",
                }

            if (
                "traffic" in doms
                and "energy" in doms
                and dom_map["traffic"].get("direction") == "low"
            ):
                t = dom_map["traffic"]
                e = dom_map["energy"]
                t_roads = list(t.get("affected_roads") or [])
                e_dir = str(e.get("direction") or "high")
                e_noun = "şebeke yükü artışı" if e_dir == "high" else "şebeke yükü düşüşü"
                if t_roads:
                    te_msg = f"{dname} ({', '.join(t_roads[:2])}) bölgesinde trafik yavaşlaması ile eşzamanlı {e_noun}"
                else:
                    te_msg = f"{dname} bölgesinde trafik yavaşlaması ile eşzamanlı {e_noun}"
                sev = _max_sev(["traffic", "energy"])
                composites[f"{did}|composite:traffic_energy"] = {
                    "district_id": did,
                    "district_name": dname,
                    "domain": "composite",
                    "metric_label": "Trafik + Enerji Yükü",
                    "unit": str(e.get("unit") or "MW"),
                    "severity": sev,
                    "method": "Çapraz-Alan Korelasyon",
                    "z_score": _max_z(["traffic", "energy"]),
                    "value": e.get("value"),
                    "baseline_value": e.get("baseline_value"),
                    "baseline_label": e.get("baseline_label") or "Normal Enerji Yükü",
                    "direction": e_dir,
                    "threshold_label": "Trafik + Enerji eşzamanlı sapma",
                    "message": te_msg,
                    "injected": injected,
                    "is_grouped": False,
                    "affected_count": 1,
                    "affected_districts": [dname],
                    "affected_roads": t_roads,
                    "related_domains": ["traffic", "energy"],
                    "domain_metrics": _build_domain_metrics(["traffic", "energy"]),
                    "correlation_rule": "traffic_energy",
                }

            if (
                "air_quality" in doms
                and "energy" in doms
                and dom_map["air_quality"].get("direction") == "high"
            ):
                aq = dom_map["air_quality"]
                e = dom_map["energy"]
                e_dir = str(e.get("direction") or "high")
                e_noun = "şebeke yükü artışı" if e_dir == "high" else "şebeke yükü düşüşü"
                aqe_msg = f"{dname} bölgesinde hava kirliliği artışı ile eşzamanlı {e_noun}"
                sev = _max_sev(["air_quality", "energy"])
                composites[f"{did}|composite:air_quality_energy"] = {
                    "district_id": did,
                    "district_name": dname,
                    "domain": "composite",
                    "metric_label": "Hava Kalitesi + Enerji",
                    "unit": str(e.get("unit") or "MW"),
                    "severity": sev,
                    "method": "Çapraz-Alan Korelasyon",
                    "z_score": _max_z(["air_quality", "energy"]),
                    "value": e.get("value"),
                    "baseline_value": e.get("baseline_value"),
                    "baseline_label": e.get("baseline_label") or "Normal Enerji Yükü",
                    "direction": e_dir,
                    "threshold_label": "Hava Kalitesi + Enerji eşzamanlı sapma",
                    "message": aqe_msg,
                    "injected": injected,
                    "is_grouped": False,
                    "affected_count": 1,
                    "affected_districts": [dname],
                    "related_domains": ["air_quality", "energy"],
                    "domain_metrics": _build_domain_metrics(["air_quality", "energy"]),
                    "correlation_rule": "air_quality_energy",
                }

        return composites

    def process_batch_hits(
        self,
        raw_hits: list[dict[str, Any]],
        observed_keys: set[tuple[str, str]],
        ts_iso: str,
        *,
        test_anomaly_active: bool = True,
        test_duration_sec: float | None = None,
        test_id: str | None = None,
    ) -> dict[str, Any]:
        """Process all raw threshold/Z-score hits for one micro-batch.

        Returns a dict containing:
        - `opened_count`: number of newly opened incidents (for cumulative counter)
        - `changed_alerts`: incidents opened, escalated, periodically updated, or resolved (for MSSQL UPSERT)
        - `feed_alerts`: ordered active + recent resolved incidents (for Redis & live UI)
        - `alert_summary`: live counts of active/critical/warning/composite/grouped/resolved incidents
        """
        now_epoch = _parse_iso_epoch(ts_iso)

        test_expired = False
        if not test_anomaly_active:
            self._active_test_id = None
            self._active_test_started_epoch = None
        else:
            has_injected_hit = any(bool(h.get("injected")) for h in raw_hits)
            if test_id and test_id != self._active_test_id:
                self._active_test_id = test_id
                self._active_test_started_epoch = now_epoch if has_injected_hit else None
            elif self._active_test_started_epoch is None and has_injected_hit:
                self._active_test_started_epoch = now_epoch

            if (
                self._active_test_started_epoch is not None
                and test_duration_sec is not None
                and test_duration_sec > 0
                and (now_epoch - self._active_test_started_epoch) >= float(test_duration_sec)
            ):
                test_expired = True
                self._active_test_id = None
                self._active_test_started_epoch = None

        if not test_anomaly_active or test_expired:
            raw_hits = [h for h in raw_hits if not h.get("injected")]

        # 0. Opening persistence filter (debounce single-sample noise for natural anomalies).
        # Injected test anomalies and already-active incidents pass immediately.
        confirmed_raw_hits: list[dict[str, Any]] = []
        hit_pairs: set[tuple[str, str]] = set()
        if self.confirm_batches <= 1:
            confirmed_raw_hits = list(raw_hits)
            self._pending_hits.clear()
        else:
            for h in raw_hits:
                did = str(h["district_id"])
                dom = str(h["domain"])
                pair = (did, dom)
                hit_pairs.add(pair)
                key = f"{did}|{dom}"
                if h.get("injected") or key in self.active_incidents:
                    self._pending_hits.pop(pair, None)
                    confirmed_raw_hits.append(h)
                    continue

                prev = self._pending_hits.get(pair)
                if prev is None:
                    self._pending_hits[pair] = {
                        "count": 1,
                        "started_at": ts_iso,
                        "started_epoch": now_epoch,
                        "last_epoch": now_epoch,
                        "peak_value": h.get("value"),
                        "peak_z_score": float(h.get("z_score") or 0.0),
                        "direction": str(h.get("direction") or "high"),
                    }
                    continue

                new_count = int(prev["count"]) + 1
                prev["count"] = new_count
                prev["last_epoch"] = now_epoch
                val = h.get("value")
                direction = str(h.get("direction") or prev.get("direction") or "high")
                if isinstance(val, (int, float)) and isinstance(prev.get("peak_value"), (int, float)):
                    if _is_more_extreme(float(val), float(prev["peak_value"]), direction):
                        prev["peak_value"] = val
                elif isinstance(val, (int, float)):
                    prev["peak_value"] = val
                z_v = float(h.get("z_score") or 0.0)
                if abs(z_v) > abs(float(prev.get("peak_z_score") or 0.0)):
                    prev["peak_z_score"] = z_v

                if new_count >= self.confirm_batches:
                    confirmed_meta = self._pending_hits.pop(pair)
                    enriched = dict(h)
                    enriched["_confirmed_started_at"] = confirmed_meta["started_at"]
                    enriched["_confirmed_started_epoch"] = confirmed_meta["started_epoch"]
                    enriched["_confirmed_count"] = new_count
                    enriched["_confirmed_peak_value"] = confirmed_meta["peak_value"]
                    enriched["_confirmed_peak_z_score"] = confirmed_meta["peak_z_score"]
                    confirmed_raw_hits.append(enriched)

            # Clear pending streaks when a pair is observed normally or goes stale
            for pair in list(self._pending_hits.keys()):
                if pair in hit_pairs:
                    continue
                if pair in observed_keys or (now_epoch - float(self._pending_hits[pair]["last_epoch"])) >= self.stale_timeout_sec:
                    self._pending_hits.pop(pair, None)

        raw_hits = confirmed_raw_hits

        # 1. Keep every affected borough as an individual incident (city-wide grouping disabled)
        candidates: dict[str, dict[str, Any]] = {}
        grouped_domains: set[str] = set()

        for h in raw_hits:
            dom = str(h["domain"])
            key = f"{h['district_id']}|{dom}"
            cand = dict(h)
            raw_sev = str(h.get("severity") or "warning")
            cand["severity"] = raw_sev if raw_sev in ("warning", "critical") else "warning"
            cand.setdefault("is_grouped", False)
            cand.setdefault("affected_count", 1)
            cand.setdefault("affected_districts", [h["district_name"]])
            cand.setdefault("related_domains", [dom])
            cand.setdefault("correlation_rule", None)
            candidates[key] = cand

        # 2. Cross-domain composite correlations (evaluated on raw single-district hits + active singletons)
        composites = self._build_composite_candidates(raw_hits)
        candidates.update(composites)

        # Track (district_id, domain) pairs covered by active or newly generated composite incidents
        # so single-domain alerts subsumed into a multi-impact card are not duplicated in the UI feed.
        subsumed_pairs_in_batch: set[tuple[str, str]] = set()
        for comp in composites.values():
            c_did = str(comp.get("district_id") or "")
            for rd in comp.get("related_domains") or []:
                subsumed_pairs_in_batch.add((c_did, str(rd)))
        for inc in self.active_incidents.values():
            if inc.get("domain") == "composite":
                if (not test_anomaly_active or test_expired) and inc.get("injected"):
                    continue
                c_did = str(inc.get("district_id") or "")
                for rd in inc.get("related_domains") or []:
                    subsumed_pairs_in_batch.add((c_did, str(rd)))

        opened_count = 0
        changed_alerts: list[dict[str, Any]] = []
        observed_domains = {dom for _, dom in observed_keys}
        observed_districts = {did for did, _ in observed_keys}

        # 3. Open new incidents or update existing active incidents
        for key, cand in candidates.items():
            existing = self.active_incidents.get(key)
            val = cand.get("value")
            z_val = float(cand.get("z_score") or 0.0)
            direction = str(cand.get("direction") or "high")
            is_single_cand = (not cand.get("is_grouped")) and cand.get("domain") != "composite"
            is_subsumed = is_single_cand and (
                (str(cand.get("district_id") or ""), str(cand.get("domain") or "")) in subsumed_pairs_in_batch
            )

            if existing is None:
                if len(self.active_incidents) >= MAX_ACTIVE_INCIDENTS:
                    continue
                started_at_val = str(cand.get("_confirmed_started_at") or ts_iso)
                started_ep_val = float(cand.get("_confirmed_started_epoch") or now_epoch)
                init_occ = max(1, int(cand.get("_confirmed_count") or 1))
                init_peak_val = cand.get("_confirmed_peak_value") if cand.get("_confirmed_peak_value") is not None else val
                init_peak_z = float(cand.get("_confirmed_peak_z_score") if cand.get("_confirmed_peak_z_score") is not None else z_val)
                init_dur = max(0, round(max(0.0, now_epoch - started_ep_val)))
                inc = {
                    "alert_id": uuid.uuid4().hex[:10],
                    "timestamp": ts_iso,
                    "started_at": started_at_val,
                    "last_seen_at": ts_iso,
                    "resolved_at": None,
                    "status": "active",
                    "duration_sec": init_dur,
                    "district_id": cand["district_id"],
                    "district_name": cand["district_name"],
                    "domain": cand["domain"],
                    "metric_label": cand.get("metric_label") or "",
                    "unit": cand.get("unit") or "",
                    "severity": cand["severity"],
                    "method": cand.get("method") or "",
                    "z_score": round(z_val, 2),
                    "peak_z_score": round(init_peak_z, 2),
                    "value": val,
                    "peak_value": init_peak_val,
                    "baseline_value": cand.get("baseline_value"),
                    "baseline_label": cand.get("baseline_label") or "Normal Değer",
                    "direction": direction,
                    "threshold_label": cand.get("threshold_label") or "",
                    "iqr_stats": cand.get("iqr_stats"),
                    "message": cand.get("message") or "",
                    "injected": bool(cand.get("injected")),
                    "occurrence_count": init_occ,
                    "is_grouped": bool(cand.get("is_grouped")),
                    "affected_count": int(cand.get("affected_count") or 1),
                    "affected_districts": list(cand.get("affected_districts") or []),
                    "affected_roads": list(cand.get("affected_roads") or []),
                    "related_domains": list(cand.get("related_domains") or []),
                    "domain_metrics": list(cand.get("domain_metrics") or []),
                    "correlation_rule": cand.get("correlation_rule"),
                    "_normal_streak": 0,
                    "_started_epoch": started_ep_val,
                    "_last_seen_epoch": now_epoch,
                    "_subsumed": is_subsumed,
                    "_exposed": not is_subsumed,
                }
                self.active_incidents[key] = inc
                if not is_subsumed:
                    opened_count += 1
                    changed_alerts.append(_public_incident(inc))
            else:
                prev_sev = str(existing["severity"])
                new_sev = str(cand["severity"])
                new_rank = SEVERITY_ORDER.get(new_sev, 0)
                prev_rank = SEVERITY_ORDER.get(prev_sev, 0)
                escalated = new_rank > prev_rank
                sev_changed = False
                if escalated:
                    # Condition worsened: raise severity immediately.
                    existing["severity"] = new_sev
                    existing["_lower_streak"] = 0
                    sev_changed = True
                elif new_rank < prev_rank:
                    # Condition improved: severity follows the CURRENT state, but only after
                    # several consecutive lower-severity batches (hysteresis, avoids flapping).
                    existing["_lower_streak"] = int(existing.get("_lower_streak", 0)) + 1
                    if existing["_lower_streak"] >= self.deescalate_batches:
                        existing["severity"] = new_sev
                        existing["_lower_streak"] = 0
                        sev_changed = True
                else:
                    existing["_lower_streak"] = 0

                existing["timestamp"] = ts_iso
                existing["last_seen_at"] = ts_iso
                existing["_last_seen_epoch"] = now_epoch
                existing["_normal_streak"] = 0
                existing["occurrence_count"] = int(existing.get("occurrence_count", 1)) + 1
                existing["duration_sec"] = max(0, round(now_epoch - float(existing["_started_epoch"])))
                existing["value"] = val
                existing["z_score"] = round(z_val, 2)
                existing["message"] = cand.get("message") or existing["message"]
                if cand.get("affected_roads"):
                    existing["affected_roads"] = list(cand.get("affected_roads") or [])
                if cand.get("domain_metrics"):
                    existing["domain_metrics"] = list(cand.get("domain_metrics") or [])
                existing["threshold_label"] = cand.get("threshold_label") or existing["threshold_label"]
                if cand.get("iqr_stats") is not None:
                    existing["iqr_stats"] = cand.get("iqr_stats")
                existing["method"] = cand.get("method") or existing["method"]
                # Preserve original injected flag so a pre-existing real incident is never turned into a test card
                existing["injected"] = bool(existing.get("injected"))

                new_metric_label = cand.get("metric_label") or existing.get("metric_label") or ""
                new_unit = cand.get("unit") or existing.get("unit") or ""
                metric_switched = (
                    new_metric_label != (existing.get("metric_label") or "")
                    or new_unit != (existing.get("unit") or "")
                )
                existing["metric_label"] = new_metric_label
                existing["unit"] = new_unit
                if cand.get("baseline_value") is not None:
                    existing["baseline_value"] = cand.get("baseline_value")
                if cand.get("baseline_label"):
                    existing["baseline_label"] = cand.get("baseline_label")
                existing["direction"] = direction

                peak_changed = False
                if metric_switched:
                    # Never compare peak values across different physical metrics/units (e.g. °C vs km/s)
                    existing["peak_value"] = val
                    peak_changed = True
                elif isinstance(val, (int, float)) and isinstance(existing.get("peak_value"), (int, float)):
                    if _is_more_extreme(float(val), float(existing["peak_value"]), direction):
                        existing["peak_value"] = val
                        peak_changed = True
                elif isinstance(val, (int, float)):
                    existing["peak_value"] = val
                    peak_changed = True

                if abs(z_val) > abs(float(existing.get("peak_z_score") or 0.0)):
                    existing["peak_z_score"] = round(z_val, 2)

                group_changed = False
                if existing.get("is_grouped"):
                    new_count = int(cand.get("affected_count") or 1)
                    if new_count != int(existing.get("affected_count") or 1):
                        group_changed = True
                    existing["affected_count"] = new_count
                    existing["affected_districts"] = list(cand.get("affected_districts") or [])
                    existing["district_name"] = cand["district_name"]

                was_exposed = bool(existing.get("_exposed", True))
                existing["_subsumed"] = is_subsumed
                if not is_subsumed:
                    if not was_exposed:
                        existing["_exposed"] = True
                        opened_count += 1
                        changed_alerts.append(_public_incident(existing))
                    elif escalated or sev_changed or peak_changed or group_changed or (existing["occurrence_count"] % 5 == 0):
                        changed_alerts.append(_public_incident(existing))

        # 4. Evaluate hysteresis / auto-resolution for active incidents not triggered in this batch
        multi_stress_districts = {
            str(inc.get("district_id") or "")
            for inc in self.active_incidents.values()
            if inc.get("domain") == "composite" and inc.get("correlation_rule") == "multi_domain_stress"
        }
        keys_to_resolve: list[str] = []
        superseded_keys: set[str] = set()
        for key, inc in list(self.active_incidents.items()):
            if (not test_anomaly_active or test_expired) and inc.get("injected"):
                keys_to_resolve.append(key)
                continue

            if key in candidates:
                continue

            did = str(inc["district_id"])
            dom = str(inc["domain"])
            is_grouped = bool(inc.get("is_grouped"))

            # If a 2-domain composite is superseded by a 3+ domain multi_domain_stress in the same borough, remove it silently
            if (
                dom == "composite"
                and inc.get("correlation_rule") != "multi_domain_stress"
                and did in multi_stress_districts
            ):
                keys_to_resolve.append(key)
                superseded_keys.add(key)
                continue

            # If a single-district incident is now subsumed by a city-wide grouped incident, resolve it cleanly
            if not is_grouped and dom in grouped_domains:
                keys_to_resolve.append(key)
                continue

            # Determine whether this incident's domain/district was actually observed in this batch
            was_observed = False
            if is_grouped:
                was_observed = dom in observed_domains
            elif dom == "composite":
                was_observed = did in observed_districts
            else:
                was_observed = (did, dom) in observed_keys

            if was_observed:
                inc["_normal_streak"] = int(inc.get("_normal_streak", 0)) + 1

            stale = (now_epoch - float(inc.get("_last_seen_epoch", now_epoch))) >= self.stale_timeout_sec
            if inc["_normal_streak"] >= self.resolve_grace_batches or stale:
                keys_to_resolve.append(key)

        for key in keys_to_resolve:
            inc = self.active_incidents.pop(key, None)
            if inc is None:
                continue
            inc["status"] = "resolved"
            inc["resolved_at"] = ts_iso
            inc["timestamp"] = ts_iso
            started_ep = float(inc.get("_started_epoch", now_epoch))
            last_seen_ep = float(inc.get("_last_seen_epoch", started_ep))
            inc["duration_sec"] = max(1, round(max(0.0, last_seen_ep - started_ep)))
            public_copy = _public_incident(inc)
            is_silent_drop = key in superseded_keys or bool(inc.get("_subsumed"))
            if not is_silent_drop:
                if not inc.get("injected"):
                    self.resolved_history.appendleft(public_copy)
                changed_alerts.append(public_copy)

        if not test_anomaly_active or test_expired:
            self.resolved_history = deque(
                (item for item in self.resolved_history if not item.get("injected")),
                maxlen=MAX_RESOLVED_HISTORY,
            )

        self._sort_resolved_history()

        # 5. Build ordered feed (hide single-domain incidents currently represented by an active composite card)
        active_subsumed_pairs: set[tuple[str, str]] = set()
        for inc in self.active_incidents.values():
            if inc.get("domain") == "composite":
                c_did = str(inc.get("district_id") or "")
                for rd in inc.get("related_domains") or []:
                    active_subsumed_pairs.add((c_did, str(rd)))

        visible_active: list[dict[str, Any]] = []
        for inc in self.active_incidents.values():
            is_single = (not inc.get("is_grouped")) and inc.get("domain") != "composite"
            if is_single and (str(inc.get("district_id") or ""), str(inc.get("domain") or "")) in active_subsumed_pairs:
                inc["_subsumed"] = True
                continue
            if is_single:
                inc["_subsumed"] = False
            visible_active.append(_public_incident(inc))

        active_sorted = sorted(
            visible_active,
            key=lambda al: (
                SEVERITY_ORDER.get(str(al.get("severity", "warning")), 0),
                1 if al.get("domain") == "composite" else 0,
                1 if al.get("is_grouped") else 0,
                str(al.get("started_at") or al.get("timestamp") or ""),
                str(al.get("alert_id") or ""),
            ),
            reverse=True,
        )
        feed_active = active_sorted[: self.feed_limit]
        feed_resolved = list(self.resolved_history)[: self.resolved_feed_limit]
        feed_alerts = feed_active + feed_resolved

        alert_summary = {
            "active_total": len(active_sorted),
            "active_critical": sum(1 for al in active_sorted if al.get("severity") == "critical"),
            "active_warning": sum(1 for al in active_sorted if al.get("severity") != "critical"),
            "active_composite": sum(1 for al in active_sorted if al.get("domain") == "composite"),
            "active_grouped": sum(1 for al in active_sorted if al.get("is_grouped")),
            "resolved_recent": len(feed_resolved),
        }

        return {
            "opened_count": opened_count,
            "changed_alerts": changed_alerts,
            "feed_alerts": feed_alerts,
            "alert_summary": alert_summary,
            "test_expired": test_expired,
        }
