from __future__ import annotations

from dataclasses import dataclass


@dataclass(slots=True)
class TriggerSnapshot:
    trigger_ok: bool
    setup_type: str
    reclaim_anchor: float
    sweep_low: float
    quality_ratio: float
    edge_fill_ratio: float
    reclaim_strength: float
    trigger_score: float


def evaluate_sweep_reclaim_trigger(
    setup_type: str,
    stabilization_pass: bool,
    quality_ratio: float,
    edge_fill_ratio: float,
    reclaim_strength: float,
    sweep_depth: float,
    reclaim_anchor: float,
    sweep_low: float,
) -> TriggerSnapshot:
    trigger_ok = (
        setup_type == "sweep_reclaim"
        and stabilization_pass
        and quality_ratio >= 0.80
        and edge_fill_ratio >= 0.85
    )
    # score used for soft ranking/logging only.
    trigger_score = (
        min(1.5, quality_ratio) * 0.35
        + min(1.5, edge_fill_ratio) * 0.35
        + min(1.5, reclaim_strength) * 0.20
        + max(0.0, min(1.0, 1.0 - sweep_depth)) * 0.10
    ) * 100.0
    return TriggerSnapshot(
        trigger_ok=trigger_ok,
        setup_type=setup_type,
        reclaim_anchor=reclaim_anchor,
        sweep_low=sweep_low,
        quality_ratio=quality_ratio,
        edge_fill_ratio=edge_fill_ratio,
        reclaim_strength=reclaim_strength,
        trigger_score=trigger_score,
    )

