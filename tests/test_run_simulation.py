"""Simülasyon çalıştırıcısı (simulation/run_simulation.py) için birim testleri.

Çalıştırma:
    python -m unittest tests/test_run_simulation.py -v
"""

from __future__ import annotations

import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

import simulation.run_simulation as rs


class TestRunSimulation(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = rs.load_config()

    def test_infer_from_sumocfg(self) -> None:
        scenario, seed = rs.infer_from_sumocfg(Path("S2_main_surge_seed101.sumocfg"))
        self.assertEqual(scenario, "S2_main_surge")
        self.assertEqual(seed, 101)

        s_none, seed_none = rs.infer_from_sumocfg(Path("invalid_name.sumocfg"))
        self.assertIsNone(s_none)
        self.assertIsNone(seed_none)

    def test_cli_args_override_tripinfo_and_emission_paths(self) -> None:
        argv = [
            "run_simulation.py",
            "--sumocfg", "simulation/generated/scenarios/S2_main_surge_seed42.sumocfg",
            "--mode", "adaptive",
            "--tripinfo-output", "experiments/results/sumo/S2_main_surge_adaptive_seed42_tripinfo.xml",
            "--emission-output", "experiments/results/sumo/S2_main_surge_adaptive_seed42_emission.xml",
        ]
        with patch.object(sys, "argv", argv):
            args = rs.parse_args(self.cfg)
            params = rs.resolve_run_params(args, self.cfg)

        self.assertEqual(params["run_id"], "S2_main_surge_adaptive_seed42")
        self.assertEqual(params["scenario"], "S2_main_surge")
        self.assertEqual(params["mode"], "adaptive")
        self.assertEqual(params["seed"], 42)
        self.assertEqual(params["tripinfo"].name, "S2_main_surge_adaptive_seed42_tripinfo.xml")
        self.assertEqual(params["emission"].name, "S2_main_surge_adaptive_seed42_emission.xml")

    def test_env_vars_supply_run_metadata_and_output_paths(self) -> None:
        env = {
            "RUN_ID": "S3_side_congestion_fixed_seed202",
            "SCENARIO": "S3_side_congestion",
            "MODE": "fixed",
            "SEED": "202",
            "TRIPINFO_OUTPUT": "experiments/results/sumo/env_tripinfo.xml",
            "EMISSION_OUTPUT": "experiments/results/sumo/env_emission.xml",
        }
        with patch.dict(os.environ, env, clear=False), patch.object(sys, "argv", ["run_simulation.py"]):
            args = rs.parse_args(self.cfg)
            params = rs.resolve_run_params(args, self.cfg)

        self.assertEqual(params["run_id"], "S3_side_congestion_fixed_seed202")
        self.assertEqual(params["scenario"], "S3_side_congestion")
        self.assertEqual(params["mode"], "fixed")
        self.assertEqual(params["seed"], 202)
        self.assertEqual(params["sumocfg"].name, "S3_side_congestion_seed202.sumocfg")
        self.assertEqual(params["tripinfo"].name, "env_tripinfo.xml")
        self.assertEqual(params["emission"].name, "env_emission.xml")

    def test_collect_junction_metrics_aggregates_lanes(self) -> None:
        lane_data = {
            "lane_a": {"veh": 4, "halt": 2, "wait": 40.0, "speed": 5.0, "occ": 0.4},
            "lane_b": {"veh": 6, "halt": 3, "wait": 60.0, "speed": 10.0, "occ": 0.6},
        }
        with (
            patch.object(rs.traci.lane, "getLastStepVehicleNumber", side_effect=lambda lid: lane_data[lid]["veh"]),
            patch.object(rs.traci.lane, "getLastStepHaltingNumber", side_effect=lambda lid: lane_data[lid]["halt"]),
            patch.object(rs.traci.lane, "getWaitingTime", side_effect=lambda lid: lane_data[lid]["wait"]),
            patch.object(rs.traci.lane, "getLastStepMeanSpeed", side_effect=lambda lid: lane_data[lid]["speed"]),
            patch.object(rs.traci.lane, "getLastStepOccupancy", side_effect=lambda lid: lane_data[lid]["occ"]),
        ):
            metrics = rs.collect_junction_metrics(["lane_a", "lane_b"])

        self.assertEqual(metrics["queue_length"], 5)
        self.assertEqual(metrics["vehicle_count"], 10)
        self.assertAlmostEqual(metrics["waiting_time"], 10.0)
        self.assertAlmostEqual(metrics["avg_speed"], 8.0)
        self.assertAlmostEqual(metrics["occupancy"], 0.5)


if __name__ == "__main__":
    unittest.main()
