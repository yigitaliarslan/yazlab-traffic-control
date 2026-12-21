"""Karar servisi (decision/decision_service.py) için birim testleri.

Çalıştırma:
    python -m unittest tests/test_decision_engine.py -v
"""

from __future__ import annotations

import unittest

from decision.decision_service import DecisionEngine, load_config


REQUIRED_DECISION_KEYS = {
    "run_id",
    "timestamp_ms",
    "source_event_ts_ms",
    "sim_step",
    "scenario",
    "mode",
    "seed",
    "junction_id",
    "density_level",
    "previous_plan",
    "selected_plan",
    "reason",
}


def make_metric(
    avg_queue: float,
    avg_waiting: float,
    *,
    scenario: str = "S2_main_surge",
    mode: str = "adaptive",
    run_id: str = "S2_main_surge_adaptive_seed42",
    junction_id: str = "K1",
    seed: int = 42,
    latest_event_ts_ms: int = 1_766_230_000_000,
) -> dict:
    return {
        "run_id": run_id,
        "window_start": "2026-12-20T14:00:00.000Z",
        "window_end": "2026-12-20T14:00:10.000Z",
        "scenario": scenario,
        "mode": mode,
        "seed": seed,
        "junction_id": junction_id,
        "avg_queue": avg_queue,
        "avg_waiting_time": avg_waiting,
        "avg_speed": 4.5,
        "avg_occupancy": 0.55,
        "latest_event_ts_ms": latest_event_ts_ms,
    }


class TestDecisionEngine(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = load_config()
        self.engine = DecisionEngine(self.cfg)

    def test_fixed_mode_is_ignored(self) -> None:
        self.assertIsNone(self.engine.evaluate(make_metric(25, 90, mode="fixed"), current_ts_ms=1_000_000))
        self.assertIsNone(self.engine.evaluate(make_metric(25, 90, mode="fixed"), current_ts_ms=1_005_000))

    def test_consecutive_windows_required_before_escalation(self) -> None:
        # 1. pencere: henüz ardışık 2 pencere dolmadığı için karar üretilmemeli
        self.assertIsNone(self.engine.evaluate(make_metric(15, 50), current_ts_ms=1_000_000))

        # 2. ardışık pencere: ana_yol_uzun planına geçmeli
        decision = self.engine.evaluate(make_metric(14, 48), current_ts_ms=1_005_000)
        self.assertIsNotNone(decision)
        assert decision is not None
        self.assertEqual(set(decision.keys()), REQUIRED_DECISION_KEYS)
        self.assertEqual(decision["density_level"], "high")
        self.assertEqual(decision["previous_plan"], "normal")
        self.assertEqual(decision["selected_plan"], "ana_yol_uzun")

    def test_hysteresis_prevents_oscillation(self) -> None:
        # Önce high seviyesine çıkar
        self.engine.evaluate(make_metric(15, 50), current_ts_ms=1_000_000)
        d1 = self.engine.evaluate(make_metric(15, 50), current_ts_ms=1_005_000)
        self.assertIsNotNone(d1)

        # high_queue=12, hysteresis_ratio=0.8 -> 9.6 üzerinde kaldığı sürece high kalmalı
        self.assertIsNone(self.engine.evaluate(make_metric(10.0, 10.0), current_ts_ms=1_050_000))
        self.assertIsNone(self.engine.evaluate(make_metric(10.0, 10.0), current_ts_ms=1_055_000))

    def test_min_control_interval_blocks_rapid_switch(self) -> None:
        self.engine.evaluate(make_metric(15, 50), current_ts_ms=1_000_000)
        d1 = self.engine.evaluate(make_metric(15, 50), current_ts_ms=1_005_000)
        self.assertIsNotNone(d1)

        # 30 sn (30_000 ms) dolmadan düşük yoğunluk gelse de plan değişmemeli
        self.assertIsNone(self.engine.evaluate(make_metric(1.0, 2.0), current_ts_ms=1_015_000))
        self.assertIsNone(self.engine.evaluate(make_metric(1.0, 2.0), current_ts_ms=1_020_000))

        # 30 sn geçtikten sonra normal plana dönmeli
        d2 = self.engine.evaluate(make_metric(1.0, 2.0), current_ts_ms=1_040_000)
        self.assertIsNotNone(d2)
        assert d2 is not None
        self.assertEqual(d2["density_level"], "low")
        self.assertEqual(d2["previous_plan"], "ana_yol_uzun")
        self.assertEqual(d2["selected_plan"], "normal")

    def test_side_congestion_selects_yan_yol_uzun(self) -> None:
        m1 = make_metric(8.0, 25.0, scenario="S3_side_congestion", run_id="S3_side_congestion_adaptive_seed42")
        m2 = make_metric(9.0, 28.0, scenario="S3_side_congestion", run_id="S3_side_congestion_adaptive_seed42")
        self.assertIsNone(self.engine.evaluate(m1, current_ts_ms=2_000_000))
        d = self.engine.evaluate(m2, current_ts_ms=2_005_000)
        self.assertIsNotNone(d)
        assert d is not None
        self.assertEqual(d["density_level"], "medium")
        self.assertEqual(d["selected_plan"], "yan_yol_uzun")

    def test_junction_states_are_isolated(self) -> None:
        self.engine.evaluate(make_metric(15, 50, junction_id="K1"), current_ts_ms=1_000_000)
        # K2 için ilk pencere, K1'in sayacından etkilenmemeli
        self.assertIsNone(self.engine.evaluate(make_metric(15, 50, junction_id="K2"), current_ts_ms=1_001_000))
        # K1'in 2. penceresi tetiklenmeli
        d_k1 = self.engine.evaluate(make_metric(15, 50, junction_id="K1"), current_ts_ms=1_005_000)
        self.assertIsNotNone(d_k1)
        assert d_k1 is not None
        self.assertEqual(d_k1["junction_id"], "K1")


if __name__ == "__main__":
    unittest.main()
