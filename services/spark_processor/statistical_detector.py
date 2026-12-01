"""Adaptive Baseline + Percentage / Unit Threshold Anomaly Detector.

Tracks two dynamic baselines without relying on sigma (MAD/Z-score) math:
1. Temporal Adaptive Baseline (Sliding-window median + EWMA) per district & domain
2. Spatial London Baseline (Cross-borough median across all 32 London districts)

Anomalies and severities (`warning` vs `critical`) are determined directly from
intuitive percentage and unit deviations relative to the dynamic baseline.
"""

from __future__ import annotations

from collections import defaultdict, deque
from typing import Any

WINDOW_MAXLEN = 40
MIN_TEMPORAL_SAMPLES = 8
MIN_SPATIAL_PEERS = 6
EWMA_ALPHA = 0.15
REGIME_SHIFT_STREAK = 4
MAX_STATE_KEYS = 384


def _median(values: list[float]) -> float:
    s = sorted(values)
    n = len(s)
    mid = n // 2
    if n % 2 == 1:
        return s[mid]
    return 0.5 * (s[mid - 1] + s[mid])


def _meets_threshold(
    value: float,
    baseline: float,
    *,
    rel_diff_min: float = 0.0,
    abs_diff_min: float = 0.0,
    direction: str = "both",
) -> tuple[bool, float, float]:
    """Return (is_exceeded, signed_pct_diff, abs_diff) against baseline."""
    diff = value - baseline
    if direction == "low" and diff >= 0.0:
        return False, 0.0, 0.0
    if direction == "high" and diff <= 0.0:
        return False, 0.0, 0.0

    abs_diff = abs(diff)
    denom = max(abs(baseline), 1e-6)
    rel_diff = abs_diff / denom
    signed_pct = round((diff / denom) * 100.0, 1)

    rel_ok = rel_diff_min <= 0.0 or rel_diff >= rel_diff_min
    abs_ok = abs_diff_min <= 0.0 or abs_diff >= abs_diff_min
    return (rel_ok and abs_ok), signed_pct, abs_diff


class AdaptiveAnomalyDetector:
    """Bounded, stateful dynamic-baseline percentage/unit anomaly detector."""

    def __init__(
        self,
        *,
        window_maxlen: int = WINDOW_MAXLEN,
        min_temporal_samples: int = MIN_TEMPORAL_SAMPLES,
        min_spatial_peers: int = MIN_SPATIAL_PEERS,
        ewma_alpha: float = EWMA_ALPHA,
        max_state_keys: int = MAX_STATE_KEYS,
    ) -> None:
        self.window_maxlen = max(10, int(window_maxlen))
        self.min_temporal_samples = max(4, int(min_temporal_samples))
        self.min_spatial_peers = max(4, int(min_spatial_peers))
        self.ewma_alpha = float(ewma_alpha)
        self.max_state_keys = max(64, int(max_state_keys))

        self.window_history: dict[tuple[str, str], deque[float]] = defaultdict(
            lambda: deque(maxlen=self.window_maxlen)
        )
        self.ewma_state: dict[tuple[str, str], tuple[float, float]] = {}
        self.outlier_streak: dict[tuple[str, str], tuple[int, int]] = {}

    def reset(self) -> None:
        self.window_history.clear()
        self.ewma_state.clear()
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
            dq = deque(cleaned, maxlen=self.window_maxlen)
            self.window_history[(did_k, dom_k)] = dq
            med = _median(cleaned)
            var = sum((x - med) ** 2 for x in cleaned) / len(cleaned)
            self.ewma_state[(did_k, dom_k)] = (med, max(var, 1e-4))

    def evaluate_temporal(
        self,
        key: tuple[str, str],
        value: float,
        *,
        is_injected: bool = False,
        freeze_baseline: bool = False,
        warn_rel_diff: float = 0.20,
        warn_abs_diff: float = 0.0,
        direction: str = "both",
        min_floor: float = 0.5,  # kept for backward-compatible signature
    ) -> tuple[bool, float, float | None]:
        """Evaluate value against district's adaptive temporal baseline (median + EWMA).

        Returns: (is_outlier, signed_pct_diff, adaptive_baseline)
        """
        if key not in self.window_history and len(self.window_history) >= self.max_state_keys:
            return False, 0.0, None

        skip_update = is_injected or freeze_baseline
        hist = self.window_history[key]
        if len(hist) < self.min_temporal_samples:
            if not skip_update:
                hist.append(value)
                prev = self.ewma_state.get(key)
                if prev is None:
                    self.ewma_state[key] = (value, max(min_floor * min_floor, 1.0))
                else:
                    ew_m, ew_v = prev
                    diff = value - ew_m
                    new_m = ew_m + self.ewma_alpha * diff
                    new_v = (1.0 - self.ewma_alpha) * (ew_v + self.ewma_alpha * diff * diff)
                    self.ewma_state[key] = (new_m, max(new_v, 1e-4))
            self.outlier_streak.pop(key, None)
            return False, 0.0, None

        samples = list(hist)
        med = _median(samples)
        ew_mean, ew_var = self.ewma_state.get(key, (med, 1.0))
        baseline = round(0.6 * med + 0.4 * ew_mean, 2)

        is_hit, signed_pct, _ = _meets_threshold(
            value,
            baseline,
            rel_diff_min=warn_rel_diff,
            abs_diff_min=warn_abs_diff,
            direction=direction,
        )

        if not is_hit:
            if not skip_update:
                hist.append(value)
                diff = value - ew_mean
                new_m = ew_mean + self.ewma_alpha * diff
                new_v = (1.0 - self.ewma_alpha) * (ew_var + self.ewma_alpha * diff * diff)
                self.ewma_state[key] = (new_m, max(new_v, 1e-4))
            self.outlier_streak.pop(key, None)
            return False, signed_pct, baseline

        if not skip_update:
            sign = 1 if value >= baseline else -1
            prev_sign, prev_count = self.outlier_streak.get(key, (0, 0))
            streak = (prev_count + 1) if prev_sign == sign else 1
            if streak >= REGIME_SHIFT_STREAK:
                # Natural sustained regime shift (e.g. rush hour or weather front): adapt smoothly
                hist.append(value)
                diff = value - ew_mean
                new_m = ew_mean + (self.ewma_alpha * 1.5) * diff
                new_v = (1.0 - self.ewma_alpha) * (ew_var + self.ewma_alpha * diff * diff)
                self.ewma_state[key] = (new_m, max(new_v, 1e-4))
                if streak >= REGIME_SHIFT_STREAK + 3:
                    hist.clear()
                    for _ in range(self.min_temporal_samples):
                        hist.append(value)
                    self.ewma_state[key] = (value, max(ew_var, 1.0))
                    self.outlier_streak.pop(key, None)
                    return False, 0.0, round(value, 2)
            self.outlier_streak[key] = (sign, streak)

        return True, signed_pct, baseline

    def evaluate_spatial(
        self,
        value: float,
        peer_values: list[float],
        *,
        warn_rel_diff: float = 0.20,
        warn_abs_diff: float = 0.0,
        direction: str = "both",
        min_floor: float = 0.04,  # kept for backward-compatible signature
    ) -> tuple[bool, float, float | None]:
        """Compare one district's metric against all peer districts in the same batch.

        Returns: (is_spatial_outlier, signed_pct_diff, spatial_median)
        """
        _ = min_floor
        if len(peer_values) < self.min_spatial_peers:
            return False, 0.0, None

        med = _median(peer_values)
        is_hit, signed_pct, _ = _meets_threshold(
            value,
            med,
            rel_diff_min=warn_rel_diff,
            abs_diff_min=warn_abs_diff,
            direction=direction,
        )
        return is_hit, signed_pct, round(med, 4)

    def combine_signals(
        self,
        *,
        measured_value: float,
        temporal_hit: bool,
        temporal_baseline: float | None,
        spatial_hit: bool,
        spatial_baseline: float | None,
        warn_rel_diff: float = 0.20,
        crit_rel_diff: float = 0.35,
        warn_abs_diff: float = 0.0,
        crit_abs_diff: float = 0.0,
        direction: str = "both",
        threshold_label: str = "",
        score_mode: str = "pct",
    ) -> dict[str, Any]:
        """Fuse temporal and spatial percentage/unit checks into a unified anomaly verdict."""
        t_ok = False
        t_pct = 0.0
        t_abs = 0.0
        if temporal_hit and temporal_baseline is not None:
            t_ok, t_pct, t_abs = _meets_threshold(
                measured_value,
                temporal_baseline,
                rel_diff_min=warn_rel_diff,
                abs_diff_min=warn_abs_diff,
                direction=direction,
            )

        s_ok = False
        s_pct = 0.0
        s_abs = 0.0
        if spatial_hit and spatial_baseline is not None:
            s_ok, s_pct, s_abs = _meets_threshold(
                measured_value,
                spatial_baseline,
                rel_diff_min=warn_rel_diff,
                abs_diff_min=warn_abs_diff,
                direction=direction,
            )

        if not t_ok and not s_ok:
            return {
                "is_anomaly": False,
                "severity": "normal",
                "z_score": 0.0,
                "method": "",
                "baseline_value": temporal_baseline if temporal_baseline is not None else spatial_baseline,
                "baseline_label": "İlçe Ortalaması",
                "direction": "high",
                "threshold_label": "",
            }

        # Choose the dominant baseline (the one with the larger practical deviation)
        use_spatial = s_ok and (
            not t_ok
            or (abs(s_abs) > abs(t_abs) if score_mode == "abs" else abs(s_pct) > abs(t_pct))
        )

        same_dir = (t_pct * s_pct) > 0.0
        if t_ok and s_ok and same_dir:
            method = "İlçe + Londra Karşılaştırması (% Fark)"
        elif use_spatial:
            method = "Londra Geneli Karşılaştırma (32 Bölge)"
        else:
            method = "İlçe Ortalaması Karşılaştırması (% Fark)"

        if use_spatial:
            baseline_val = spatial_baseline
            baseline_label = "Londra Medyanı"
            signed_pct = s_pct
        else:
            baseline_val = temporal_baseline
            baseline_label = "İlçe Ortalaması"
            signed_pct = t_pct

        assert baseline_val is not None
        diff = measured_value - baseline_val
        is_crit, _, _ = _meets_threshold(
            measured_value,
            baseline_val,
            rel_diff_min=crit_rel_diff,
            abs_diff_min=crit_abs_diff,
            direction=direction,
        )
        severity = "critical" if is_crit else "warning"
        dir_label = "high" if diff >= 0.0 else "low"
        # Store numeric deviation magnitude (signed % or signed unit diff) for DB & sorting
        score_val = round(diff, 1) if score_mode == "abs" else signed_pct

        return {
            "is_anomaly": True,
            "severity": severity,
            "z_score": score_val,
            "method": method,
            "baseline_value": round(baseline_val, 2),
            "baseline_label": baseline_label,
            "direction": dir_label,
            "threshold_label": threshold_label,
        }
