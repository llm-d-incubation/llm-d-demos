#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline validation tests for cross-plane-disaggregated-agent/bench."""

from __future__ import annotations

import ast
import importlib.util
import json
import pathlib
import sys
import types
import unittest
from unittest import mock

BENCH_DIR = pathlib.Path(__file__).resolve().parent
RESULTS_JSON = BENCH_DIR / "results" / "live_gke_topo2_results.json"
BENCH_SCRIPT = BENCH_DIR / "run_live_gke_topo2_bench.py"
CHART_SCRIPT = BENCH_DIR / "generate_charts.py"


class TestTopo2BenchArtifacts(unittest.TestCase):
    def test_results_json_invariants(self) -> None:
        data = json.loads(RESULTS_JSON.read_text(encoding="utf-8"))
        self.assertEqual(data["benchmark"], "live_gke_topo2_fixed_capacity_sweep")
        self.assertEqual(data["fixed_pool"]["fixed_max_simultaneous_running_actors"], 4)

        pubsub = data["pubsub_e2e_verification"]
        self.assertEqual(pubsub["requests_total"], 6)
        self.assertEqual(pubsub["requests_succeeded"], 6)
        self.assertEqual(pubsub["requests_failed"], 0)

        cells = data["cells"]
        self.assertEqual(len(cells), 12)
        seen_keys = {(c["arm"], c["concurrency"]) for c in cells}
        for n in (4, 8, 12):
            for arm in ("baseline", "o1_suspend", "o1_o2_o3_frame1_stateless", "full_cross_plane"):
                self.assertIn((arm, n), seen_keys)

        for cell in cells:
            self.assertEqual(cell["peak_running_actors"], 4)
            self.assertEqual(cell["xplane_deltas"]["control_errors_fail_open"], 0)
            if cell["arm"] != "baseline":
                self.assertEqual(cell["sessions_succeeded"], cell["concurrency"])

    def test_bench_and_chart_scripts_define_expected_arms(self) -> None:
        bench_tree = ast.parse(BENCH_SCRIPT.read_text(encoding="utf-8"))
        chart_tree = ast.parse(CHART_SCRIPT.read_text(encoding="utf-8"))

        bench_funcs = {
            node.name for node in ast.walk(bench_tree) if isinstance(node, ast.FunctionDef)
        }
        chart_funcs = {
            node.name for node in ast.walk(chart_tree) if isinstance(node, ast.FunctionDef)
        }
        self.assertIn("parse_args", bench_funcs)
        self.assertIn("build_session_context", bench_funcs)
        self.assertIn("plot_capacity_sweep", chart_funcs)
        self.assertIn("plot_latency_and_planes", chart_funcs)

        chart_src = CHART_SCRIPT.read_text(encoding="utf-8")
        for arm in ("baseline", "o1_suspend", "o1_o2_o3_frame1_stateless", "full_cross_plane"):
            self.assertIn(arm, chart_src)

    def test_png_artifacts_non_empty(self) -> None:
        results_dir = BENCH_DIR / "results"
        docs_dir = BENCH_DIR.parent / "docs" / "images"
        for name in (
            "live_gke_topo2_capacity_sweep.png",
            "live_gke_topo2_latency_and_planes.png",
        ):
            self.assertFalse((results_dir / name).exists(), f"duplicate chart should not exist in {results_dir / name}")
            path = docs_dir / name
            self.assertTrue(path.is_file(), f"missing chart {path}")
            raw = path.read_bytes()
            self.assertTrue(raw.startswith(b"\x89PNG\r\n\x1a\n"), f"invalid PNG header: {path}")
            self.assertGreater(len(raw), 10240)


    def test_parse_args_skips_pubsub_by_default(self) -> None:
        fake_aiohttp = types.ModuleType("aiohttp")
        fake_aiohttp.web = types.ModuleType("aiohttp.web")
        fake_aiohttp.ClientSession = object
        fake_aiohttp.ClientTimeout = object
        fake_aiohttp.TCPConnector = object
        with mock.patch.dict(
            sys.modules,
            {"aiohttp": fake_aiohttp, "aiohttp.web": fake_aiohttp.web},
        ):
            spec = importlib.util.spec_from_file_location("bench_runner_test", BENCH_SCRIPT)
            assert spec is not None and spec.loader is not None
            mod = importlib.util.module_from_spec(spec)
            sys.modules["bench_runner_test"] = mod
            try:
                spec.loader.exec_module(mod)
                self.assertTrue(mod.parse_args([]).skip_pubsub_check)
                self.assertTrue(mod.parse_args(["--skip-pubsub-check"]).skip_pubsub_check)
                self.assertFalse(mod.parse_args(["--run-pubsub-check"]).skip_pubsub_check)
            finally:
                sys.modules.pop("bench_runner_test", None)


if __name__ == "__main__":
    unittest.main()
