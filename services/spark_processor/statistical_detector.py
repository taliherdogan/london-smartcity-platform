"""Interquartile Range (IQR — Tukey Fences) Anomaly Detector.

Tracks a bounded sliding window per (district, domain) and detects anomalies
purely using Quartiles and Interquartile Range (IQR = Q3 - Q1):
- Q1: 25th percentile (linear interpolation)
- Q3: 75th percentile (linear interpolation)
- Midhinge baseline: (Q1 + Q3) / 2
- Effective IQR: max(Q3 - Q1, min_iqr) to avoid false positives on flat windows
- Warning fence:  value < Q1 - 1.5 * IQR  or  value > Q3 + 1.5 * IQR
- Critical fence: value < Q1 - 3.0 * IQR  or  value > Q3 + 3.0 * IQR
"""

from __future__ import annotations

import math
from collections import defaultdict, deque
from typing import Any

WINDOW_MAXLEN = 120
MIN_TEMPORAL_SAMPLES = 8
WARN_IQR_MULTIPLIER = 1.5
CRIT_IQR_MULTIPLIER = 3.0
MAX_STATE_KEYS = 384


def _percentile(sorted_values: list[float], p: float) -> float:
    """Compute linear-interpolated percentile p in [0.0, 1.0] on a non-empty sorted list."""
    n = len(sorted_values)
    if n == 1:
        return sorted_values[0]
    pos = p * (n - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return sorted_values[lo]
    frac = pos - lo
    return sorted_values[lo] + frac * (sorted_values[hi] - sorted_values[lo])


def compute_iqr_bounds(
    values: list[float],
    *,
    min_iqr: float = 1.0,
    warn_multiplier: float = WARN_IQR_MULTIPLIER,
    crit_multiplier: float = CRIT_IQR_MULTIPLIER,
) -> dict[str, float]:
    """Compute Q1, Q3, IQR, midhinge, and Tukey 1.5xIQR (warning) / 3.0xIQR (critical) fences."""
    s = sorted(values)
    q1 = _percentile(s, 0.25)
    q3 = _percentile(s, 0.75)
    raw_iqr = max(0.0, q3 - q1)
    eff_iqr = max(raw_iqr, max(min_iqr, 1e-6))
    midhinge = 0.5 * (q1 + q3)
    return {
        "q1": q1,
        "q3": q3,
        "iqr": raw_iqr,
        "effective_iqr": eff_iqr,
        "midhinge": midhinge,
        "warn_low": q1 - warn_multiplier * eff_iqr,
        "warn_high": q3 + warn_multiplier * eff_iqr,
        "crit_low": q1 - crit_multiplier * eff_iqr,
        "crit_high": q3 + crit_multiplier * eff_iqr,
    }


class AdaptiveAnomalyDetector:
    """Bounded, stateful sliding-window IQR (Interquartile Range) anomaly detector."""

    def __init__(
        self,
        *,
        window_maxlen: int = WINDOW_MAXLEN,
        min_temporal_samples: int = MIN_TEMPORAL_SAMPLES,
        warn_multiplier: float = WARN_IQR_MULTIPLIER,
        crit_multiplier: float = CRIT_IQR_MULTIPLIER,
        max_state_keys: int = MAX_STATE_KEYS,
    ) -> None:
        self.window_maxlen = max(10, window_maxlen)
        self.min_temporal_samples = max(4, min_temporal_samples)
        self.warn_multiplier = warn_multiplier
        self.crit_multiplier = max(warn_multiplier, crit_multiplier)
        self.max_state_keys = max(64, max_state_keys)

        self.window_history: dict[tuple[str, str], deque[float]] = defaultdict(
            lambda: deque(maxlen=self.window_maxlen)
        )
        self.outlier_streak: dict[tuple[str, str], tuple[int, int]] = {}

    def reset(self) -> None:
        self.window_history.clear()
        self.outlier_streak.clear()

    def export_windows(self) -> dict[str, list[float]]:
        return {f"{k[0]}|{k[1]}": list(v) for k, v in self.window_history.items()}

    def restore_windows(self, saved: Any, valid_districts: set[str] | None = None) -> None:
        if not isinstance(saved, dict):
            return
        for composite_key, vals in saved.items():
            if "|" not in str(composite_key) or not isinstance(vals, list):
                continue
            if len(self.window_history) >= self.max_state_keys:
                break
            did_k, dom_k = str(composite_key).split("|", 1)
            if valid_districts is not None and did_k not in valid_districts:
                continue
            cleaned = [float(v) for v in vals[-self.window_maxlen :]]
            if not cleaned:
                continue
            self.window_history[(did_k, dom_k)] = deque(cleaned, maxlen=self.window_maxlen)

    def _normal_verdict(self, baseline_value: float | None = None) -> dict[str, Any]:
        return {
            "is_anomaly": False,
            "severity": "normal",
            "z_score": 0.0,
            "method": "",
            "baseline_value": round(baseline_value, 2) if baseline_value is not None else None,
            "baseline_label": "IQR Normal Merkezi",
            "direction": "high",
            "threshold_label": "",
            "iqr_stats": None,
        }

    def evaluate_iqr(
        self,
        key: tuple[str, str],
        value: float,
        *,
        is_injected: bool = False,
        freeze_baseline: bool = False,
        min_iqr: float = 1.0,
        warn_multiplier: float | None = None,
        crit_multiplier: float | None = None,
        direction: str = "both",
        threshold_label: str = "",
        crit_threshold_label: str = "",
        score_mode: str = "pct",
        display_scale: float = 1.0,
        guardrail_low: float | None = None,
        guardrail_high: float | None = None,
        regime_shift_batches: int | None = None,
    ) -> dict[str, Any]:
        """Evaluate value against district's sliding-window 1.5xIQR (warning) and 3.0xIQR (critical) fences.

        Returns a unified verdict dictionary with `is_anomaly`, `severity` ("warning" | "critical"),
        `baseline_value` (midhinge), `z_score` (signed % or unit diff), and `iqr_stats`.
        """
        if key not in self.window_history and len(self.window_history) >= self.max_state_keys:
            return self._normal_verdict(None)

        skip_update = is_injected or freeze_baseline
        hist = self.window_history[key]
        if len(hist) < self.min_temporal_samples:
            if not skip_update:
                hist.append(value)
            self.outlier_streak.pop(key, None)
            return self._normal_verdict(None)

        w_mult = self.warn_multiplier if warn_multiplier is None else warn_multiplier
        c_mult = self.crit_multiplier if crit_multiplier is None else crit_multiplier
        c_mult = max(w_mult, c_mult)
        bounds = compute_iqr_bounds(
            list(hist),
            min_iqr=min_iqr,
            warn_multiplier=w_mult,
            crit_multiplier=c_mult,
        )

        q1 = bounds["q1"]
        q3 = bounds["q3"]
        raw_iqr = bounds["iqr"]
        eff_iqr = bounds["effective_iqr"]
        midhinge = bounds["midhinge"]
        warn_low = bounds["warn_low"]
        warn_high = bounds["warn_high"]
        crit_low = bounds["crit_low"]
        crit_high = bounds["crit_high"]

        low_warn = direction in ("low", "both") and value < warn_low
        high_warn = direction in ("high", "both") and value > warn_high
        guardrail_hit_low = (
            guardrail_low is not None and direction in ("low", "both") and value <= guardrail_low
        )
        guardrail_hit_high = (
            guardrail_high is not None and direction in ("high", "both") and value >= guardrail_high
        )
        in_guardrail = guardrail_hit_low or guardrail_hit_high
        is_hit = low_warn or high_warn or in_guardrail

        if not is_hit:
            if not skip_update:
                hist.append(value)
            self.outlier_streak.pop(key, None)
            return self._normal_verdict(midhinge * display_scale)

        low_crit = direction in ("low", "both") and value < crit_low
        high_crit = direction in ("high", "both") and value > crit_high
        is_crit = low_crit or high_crit

        # Never absorb anomalies into the 120-sample baseline window by default.
        # Only domains that explicitly opt in via `regime_shift_batches` (e.g. diurnal
        # temperature shifts) smoothly append sustained, non-critical, non-guardrail
        # warning values after the configured streak without clearing window history.
        if (
            regime_shift_batches is not None
            and regime_shift_batches >= 1
            and not skip_update
            and not is_crit
            and not in_guardrail
        ):
            sign = 1 if value >= midhinge else -1
            prev_sign, prev_count = self.outlier_streak.get(key, (0, 0))
            streak = (prev_count + 1) if prev_sign == sign else 1
            if streak >= regime_shift_batches:
                hist.append(value)
            self.outlier_streak[key] = (sign, streak)
        elif not skip_update:
            self.outlier_streak.pop(key, None)

        severity = "critical" if is_crit else "warning"
        dir_label = "low" if (low_warn or guardrail_hit_low) else "high"

        iqr_distance = ((q1 - value) / eff_iqr) if dir_label == "low" else ((value - q3) / eff_iqr)

        scaled_val = value * display_scale
        scaled_base = midhinge * display_scale
        diff = scaled_val - scaled_base
        denom = max(abs(scaled_base), 1e-6)
        signed_pct = round((diff / denom) * 100.0, 1)
        score_val = round(diff, 1) if score_mode == "abs" else signed_pct

        scale = display_scale
        iqr_stats = {
            "q1": round(q1 * scale, 2),
            "q3": round(q3 * scale, 2),
            "iqr": round(raw_iqr * scale, 2),
            "effective_iqr": round(eff_iqr * scale, 2),
            "warn_low": round(warn_low * scale, 2),
            "warn_high": round(warn_high * scale, 2),
            "crit_low": round(crit_low * scale, 2),
            "crit_high": round(crit_high * scale, 2),
            "warn_multiplier": w_mult,
            "crit_multiplier": c_mult,
            "iqr_multiplier": round(iqr_distance, 2),
            "direction": direction,
        }

        if is_crit:
            resolved_label = crit_threshold_label or "3.0×IQR Kritik"
        else:
            resolved_label = threshold_label or "1.5×IQR Uyarı"
        return {
            "is_anomaly": True,
            "severity": severity,
            "z_score": score_val,
            "method": "Çeyrekler Açıklığı (IQR)",
            "baseline_value": round(scaled_base, 2),
            "baseline_label": "IQR Normal Merkezi",
            "direction": dir_label,
            "threshold_label": resolved_label,
            "iqr_stats": iqr_stats,
        }


IQRAnomalyDetector = AdaptiveAnomalyDetector
