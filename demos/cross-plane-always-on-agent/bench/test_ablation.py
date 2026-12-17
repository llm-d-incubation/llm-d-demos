# SPDX-License-Identifier: Apache-2.0
"""Verification tests for TraceLab 5-arm ablation simulator and live CPO E2E microbenchmark.

Enforces strict scientific invariants:
  - 50/50 train/test session split is strictly disjoint (zero data leakage)
  - Causal LLM predictor never peeks at current round output_tokens
  - Exact physics constants (Qwen3-32B BF16 KV = 262,144 B/tok, PCIe 24 GB/s)
  - Monotonicity: oracle >= combined >= baseline on all savings metrics
  - Exact zero cross-plane bleed: plane_a has 0 KV changes; plane_b has 0 actor changes
  - Predictor classification F1 & confusion matrix arithmetic identities
  - Live CPO E2E microbenchmark fail-hard + replay-hit loop verification
"""

from __future__ import annotations

import copy
import json
import math
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any

import pytest

from cpo_e2e_bench import (
    BENCH_MODES,
    _dns1123_label,
    _router_proxy_needs_rebuild,
    check_cpo_health,
    extract_go_vcs_metadata,
    main as cpo_e2e_bench_main,
    run_live_cpo_benchmark,
    run_single_turn,
)
from run_tracelab_ablation import (
    ACTOR_PROFILES,
    ACTOR_RAM_GIB_ACTIVE,
    ACTOR_VCPU_ACTIVE,
    ARMS,
    DEFAULT_DATASET_PATH,
    KV_BYTES_PER_TOKEN,
    CausalTraceLabPredictor,
    _simulate_plane_a_round,
    compute_round_llm_timing,
    load_sessions,
    run_full_experiment,
    split_sessions_stratified_50_50,
)


@pytest.fixture(scope="module")
def full_experiment() -> tuple[dict[str, Any], dict[str, Any]]:
    return run_full_experiment(DEFAULT_DATASET_PATH)


def test_dataset_train_test_split_is_strictly_disjoint_and_stratified() -> None:
    sessions = load_sessions(DEFAULT_DATASET_PATH)
    assert len(sessions) == 200

    train, test = split_sessions_stratified_50_50(sessions)
    assert len(train) == 100
    assert len(test) == 100

    train_ids = {s["session_id"] for s in train}
    test_ids = {s["session_id"] for s in test}
    assert len(train_ids & test_ids) == 0
    assert len(train_ids | test_ids) == 200

    # Stratified 50/50 by provider (132 claude -> 66/66, 68 codex -> 34/34)
    train_claude = sum(1 for s in train if s["provider"] == "claude")
    test_claude = sum(1 for s in test if s["provider"] == "claude")
    train_codex = sum(1 for s in train if s["provider"] == "codex")
    test_codex = sum(1 for s in test if s["provider"] == "codex")
    assert train_claude == 66 and test_claude == 66
    assert train_codex == 34 and test_codex == 34


def test_causal_llm_predictor_has_zero_current_round_output_leakage() -> None:
    sessions = load_sessions(DEFAULT_DATASET_PATH)
    train, test = split_sessions_stratified_50_50(sessions)
    pred = CausalTraceLabPredictor.fit(train)

    sample_sess = test[0]
    r0 = sample_sess["rounds"][0]
    p_orig = pred.predict_llm(
        provider=sample_sess["provider"],
        input_tokens_total=r0["input_tokens_total"],
        prefix_tokens=r0["prefix_tokens"],
        newly_append_tokens=r0["newly_append_tokens"],
        prev_output_ewma=None,
    )
    # Mutating current round's true output_tokens must not affect PreRequest prediction
    r0_mut = copy.deepcopy(r0)
    r0_mut["output_tokens"] = 999_999
    p_mut = pred.predict_llm(
        provider=sample_sess["provider"],
        input_tokens_total=r0_mut["input_tokens_total"],
        prefix_tokens=r0_mut["prefix_tokens"],
        newly_append_tokens=r0_mut["newly_append_tokens"],
        prev_output_ewma=None,
    )
    assert p_orig == p_mut


def test_calibrated_physics_constants() -> None:
    # Exact Qwen3-32B BF16 GQA formula: 2 * 64 * 8 * 128 * 2 = 262,144 B/tok
    assert KV_BYTES_PER_TOKEN == 262_144
    assert ACTOR_VCPU_ACTIVE == 2.0
    assert ACTOR_RAM_GIB_ACTIVE == 4.0

    assert ACTOR_PROFILES["grpc_control_plane"].t_suspend_ms == 64.0
    assert ACTOR_PROFILES["grpc_control_plane"].t_resume_ms == 93.0
    assert ACTOR_PROFILES["grpc_control_plane"].t_wake_total_ms == 293.0
    assert ACTOR_PROFILES["cli_http_wake"].t_suspend_ms == 182.0
    assert ACTOR_PROFILES["cli_http_wake"].t_resume_ms == 803.0

    ttft, dec, tot = compute_round_llm_timing(
        {"newly_append_tokens": 12000, "prefix_tokens": 10000, "output_tokens": 50}
    )
    assert math.isclose(ttft, 120.0 + 1000.0 + 20.0, rel_tol=1e-9)
    assert math.isclose(dec, 1000.0, rel_tol=1e-9)
    assert math.isclose(tot, 2140.0, rel_tol=1e-9)


def test_five_arm_monotonicity_and_zero_cross_plane_bleed(
    full_experiment: tuple[dict[str, Any], dict[str, Any]],
) -> None:
    ablation, _ = full_experiment
    assert ablation["provenance"]["train_test_overlap_count"] == 0
    assert ablation["provenance"]["train_sessions"] == 100
    assert ablation["provenance"]["test_sessions"] == 100

    for prof_name in ("grpc_control_plane", "cli_http_wake"):
        arms = ablation["profiles"][prof_name]["arms"]
        assert set(arms.keys()) == set(ARMS)

        base = arms["baseline"]
        pa = arms["plane_a_actor_only"]
        pb = arms["plane_b_kv_only"]
        comb = arms["combined_cross_plane"]
        ora = arms["oracle_upper_bound"]

        # Baseline invariants
        assert base["actor_vcpu_savings_pct"] == 0.0
        assert base["hbm_gib_sec_savings_pct"] == 0.0
        assert base["suspend_count"] == 0
        assert base["kv_offload_count"] == 0
        assert base["net_latency_overhead_pct"] == 0.0

        # Plane A has EXACTLY zero KV changes
        assert pa["kv_offload_count"] == 0
        assert pa["hbm_gib_sec"] == base["hbm_gib_sec"]
        assert pa["hbm_gib_sec_savings_pct"] == 0.0
        assert pa["tool_idle_hbm_savings_pct"] == 0.0
        assert pa["kv_reload_stall_mean_ms"] == 0.0
        assert pa["effective_kv_concurrency_multiplier"] == 1.0
        assert pa["actor_vcpu_savings_pct"] > 0.0

        # Plane B has EXACTLY zero actor changes
        assert pb["suspend_count"] == 0
        assert pb["suspended_actor_sec"] == 0.0
        assert pb["actor_vcpu_sec"] == base["actor_vcpu_sec"]
        assert pb["actor_ram_gib_sec"] == base["actor_ram_gib_sec"]
        assert pb["actor_vcpu_savings_pct"] == 0.0
        assert pb["added_wake_latency_mean_ms"] == 0.0
        assert pb["hbm_gib_sec_savings_pct"] > 0.0

        # Combined arm matches Plane A on actor plane and Plane B on KV plane
        assert comb["actor_vcpu_sec"] == pa["actor_vcpu_sec"]
        assert comb["hbm_gib_sec"] == pb["hbm_gib_sec"]
        assert comb["actor_vcpu_savings_pct"] == pa["actor_vcpu_savings_pct"]
        assert comb["hbm_gib_sec_savings_pct"] == pb["hbm_gib_sec_savings_pct"]

        # Strict monotonicity: oracle >= combined >= baseline
        assert ora["actor_vcpu_savings_pct"] >= comb["actor_vcpu_savings_pct"] >= 0.0
        assert ora["hbm_gib_sec_savings_pct"] >= comb["hbm_gib_sec_savings_pct"] >= 0.0
        assert ora["tool_idle_hbm_savings_pct"] >= comb["tool_idle_hbm_savings_pct"] >= 0.0
        assert ora["actor_vcpu_sec"] <= comb["actor_vcpu_sec"] <= base["actor_vcpu_sec"]
        assert ora["hbm_gib_sec"] <= comb["hbm_gib_sec"] <= base["hbm_gib_sec"]
        assert ora["effective_kv_concurrency_multiplier"] >= comb["effective_kv_concurrency_multiplier"] >= 1.0
        assert ora["net_latency_overhead_pct"] == 0.0

        # Effective KV concurrency multiplier formula check
        for arm_name, a in arms.items():
            expected_mult = base["hbm_gib_sec"] / a["hbm_gib_sec"]
            assert math.isclose(
                a["effective_kv_concurrency_multiplier"], expected_mult, abs_tol=1e-3
            ), f"{prof_name}/{arm_name} multiplier mismatch"


def test_sensitivity_sweeps_and_prewarm_monotonicity(
    full_experiment: tuple[dict[str, Any], dict[str, Any]],
) -> None:
    ablation, _ = full_experiment
    sens = ablation["sensitivity"]

    # Plane A sweep covers all 5 required thresholds and suspend count is non-increasing
    for prof_name in ("grpc_control_plane", "cli_http_wake"):
        rows = sens["plane_a_suspend_threshold_sweep"][prof_name]
        assert [r["suspend_threshold_ms"] for r in rows] == [500.0, 1000.0, 1500.0, 2500.0, 5000.0]
        counts = [r["suspend_count"] for r in rows]
        assert counts == sorted(counts, reverse=True)

    # Plane B sweep covers all 5 required thresholds and offload count is non-increasing
    b_rows = sens["plane_b_kv_offload_threshold_sweep"]
    assert [r["kv_offload_threshold_ms"] for r in b_rows] == [500.0, 1000.0, 1500.0, 3000.0, 5000.0]
    b_counts = [r["kv_offload_count"] for r in b_rows]
    assert b_counts == sorted(b_counts, reverse=True)

    # Every prewarm strategy remains bounded by oracle ceiling
    for prof_name in ("grpc_control_plane", "cli_http_wake"):
        ora = ablation["profiles"][prof_name]["arms"]["oracle_upper_bound"]
        for strat, row in sens["prewarm_strategy_comparison"][prof_name].items():
            assert row["actor_vcpu_savings_pct"] <= ora["actor_vcpu_savings_pct"] + 1e-6, (
                f"{prof_name}/{strat} exceeded oracle"
            )


def test_predictor_accuracy_math_identities(
    full_experiment: tuple[dict[str, Any], dict[str, Any]],
) -> None:
    _, accuracy = full_experiment
    he = accuracy["holdout_evaluation"]

    for section, count_key in (
        (he["llm_predictor"]["suspend_classification_by_threshold"], he["llm_predictor"]["regression_mean_estimator"]["count"]),
        (he["tool_predictor"]["kv_offload_classification_by_threshold"], he["tool_predictor"]["regression_p75_estimator"]["count"]),
    ):
        assert count_key > 0
        for th, row in section.items():
            assert row["tp"] + row["fp"] + row["tn"] + row["fn"] == count_key, f"count mismatch at {th}"
            p, r, f1 = row["precision"], row["recall"], row["f1"]
            expected_f1 = (2.0 * p * r / (p + r)) if (p + r) > 0 else 0.0
            assert abs(f1 - expected_f1) < 1e-3, f"F1 mismatch at {th}: {f1} vs {expected_f1}"


def test_no_nan_inf_or_negative_zero_in_serialized_json(
    full_experiment: tuple[dict[str, Any], dict[str, Any]],
) -> None:
    ablation, accuracy = full_experiment
    for doc in (ablation, accuracy):
        raw = json.dumps(doc, allow_nan=False)
        assert "-0.0," not in raw
        assert "-0.0\n" not in raw
        assert "\u2014" not in raw


def test_cpo_e2e_bench_fails_hard_when_server_unreachable() -> None:
    with pytest.raises(ConnectionError):
        check_cpo_health("http://127.0.0.1:19999", timeout_s=0.5)


def test_cpo_e2e_bench_against_mock_cpo_server(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify live xplane HTTP microbenchmark end-to-end including 503 suspend -> replay hit."""
    state: dict[str, Any] = {
        "config": {
            "plane_a_enabled": True,
            "plane_b_enabled": True,
            "infer_mode": "direct-sync",
        },
        "metrics": {
            "direct_sync_requests": 0,
            "actor_suspends_triggered": 0,
            "actor_prewarms_triggered": 0,
            "replay_hits": 0,
            "kv_offloads_triggered": 0,
            "kv_prefetches_triggered": 0,
            "response_plane_b_triggers": 0,
        },
        "store": {},
    }

    class MockXPlaneHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send(self, code: int, body: dict[str, Any], extra_headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            if self.path == "/healthz":
                self._send(200, {"ok": True})
            elif self.path == "/v1alpha/config":
                self._send(200, state["config"])
            elif self.path == "/v1alpha/metrics":
                self._send(200, state["metrics"])
            else:
                self._send(404, {"error": "not found"})

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            body = json.loads(raw)

            if self.path == "/v1alpha/config":
                if "infer_mode" in body:
                    self._send(400, {"error": "unknown field infer_mode"})
                    return
                state["config"].update(body)
                self._send(200, state["config"])
                return

            if self.path == "/v1/chat/completions":
                seen_actors.append(self.headers.get("X-Actor-Name", ""))
                seen_models.append(body.get("model", ""))
                call_id = self.headers.get("X-Agent-Call-Id", "")
                if call_id in state["store"]:
                    state["metrics"]["replay_hits"] += 1
                    self._send(
                        200,
                        state["store"][call_id],
                        extra_headers={"X-CPO-Replay-Hit": "true"},
                    )
                    return

                state["metrics"]["direct_sync_requests"] += 1
                resp = {"id": call_id, "choices": [{"message": {"role": "assistant", "content": "ok"}}]}
                if state["config"].get("plane_b_enabled"):
                    state["metrics"]["kv_offloads_triggered"] += 1
                    state["metrics"]["kv_prefetches_triggered"] += 1
                    state["metrics"]["response_plane_b_triggers"] += 1
                if state["config"].get("plane_a_enabled"):
                    state["store"][call_id] = resp
                    state["metrics"]["actor_suspends_triggered"] += 1
                    state["metrics"]["actor_prewarms_triggered"] += 1
                    self._send(
                        503,
                        {"status": "suspended"},
                        extra_headers={"X-CPO-Suspended": "true", "X-Agent-Call-Id": call_id},
                    )
                    return

                self._send(200, resp)
                return

            self._send(404, {"error": "not found"})

    seen_actors: list[str] = []
    seen_models: list[str] = []
    server = HTTPServer(("127.0.0.1", 0), MockXPlaneHandler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        res = run_live_cpo_benchmark(
            cpo_url=f"http://127.0.0.1:{port}",
            cpo_admin_url=f"http://127.0.0.1:{port}",
            rounds_per_run=3,
            repeats=2,
            wake_retry_delay_ms=1.0,
        )
        assert res["config"]["model"] == "Qwen/Qwen3-32B"
        assert res["modes"]["baseline"]["total_errors"] == 0
        assert res["modes"]["baseline"]["total_suspend_events"] == 0
        assert res["modes"]["plane_a_actor_only"]["total_suspend_events"] == 6
        assert res["modes"]["plane_a_actor_only"]["total_replay_hits"] == 6
        assert res["modes"]["plane_a_actor_only"]["replay_hit_p50_median_ms"] is not None
        assert res["modes"]["combined_cross_plane"]["total_errors"] == 0
        assert res["modes"]["combined_cross_plane"]["total_replay_hits"] == 6
        assert all(a.startswith("actor-") for a in seen_actors)
        assert seen_models and all(m == "Qwen/Qwen3-32B" for m in seen_models)

        seen_actors.clear()
        seen_models.clear()
        res_ns = run_live_cpo_benchmark(
            cpo_url=f"http://127.0.0.1:{port}",
            cpo_admin_url=f"http://127.0.0.1:{port}",
            rounds_per_run=1,
            repeats=1,
            wake_retry_delay_ms=1.0,
            atespace="agent-hermes-interactive",
            model="custom/qwen3-override",
        )
        assert res_ns["config"]["atespace"] == "agent-hermes-interactive"
        assert res_ns["config"]["model"] == "custom/qwen3-override"
        assert seen_actors and all(
            a.startswith("agent-hermes-interactive/actor-") for a in seen_actors
        )
        assert seen_models and all(m == "custom/qwen3-override" for m in seen_models)

        seen_actors.clear()
        seen_models.clear()
        cli_out = tmp_path / "cli_e2e_out.json"
        monkeypatch.setattr(
            sys,
            "argv",
            [
                "cpo_e2e_bench.py",
                "--cpo-url",
                f"http://127.0.0.1:{port}",
                "--cpo-admin-url",
                f"http://127.0.0.1:{port}",
                "--atespace",
                "agent-hermes-interactive",
                "--model",
                "cli/custom-model",
                "--rounds",
                "1",
                "--repeats",
                "1",
                "--wake-retry-delay-ms",
                "1",
                "--output",
                str(cli_out),
            ],
        )
        assert cpo_e2e_bench_main() == 0
        assert seen_models and all(m == "cli/custom-model" for m in seen_models)
        cli_data = json.loads(cli_out.read_text(encoding="utf-8"))
        assert cli_data["config"]["model"] == "cli/custom-model"
        assert cli_data["config"]["atespace"] == "agent-hermes-interactive"
        assert cli_data["modes"]["plane_a_actor_only"]["total_replay_hits"] == 1
    finally:
        server.shutdown()
        server.server_close()


def test_cpo_e2e_bench_rejects_empty_model() -> None:
    with pytest.raises(ValueError, match="model"):
        run_single_turn("http://127.0.0.1:19999", "s1", "a1", "c1", "hi", model="   ")
    with pytest.raises(ValueError, match="model"):
        run_live_cpo_benchmark("http://127.0.0.1:19999", model="")


def test_cpo_e2e_bench_dns1123_label_helper() -> None:
    assert _dns1123_label("bench-plane_a_actor_only-r0") == "bench-plane-a-actor-only-r0"
    assert _dns1123_label("  __Mixed_Case.Label!!__  ") == "mixed-case-label"
    truncated = _dns1123_label("a" * 62 + "_b")
    assert truncated == "a" * 62
    assert len(truncated) <= 63
    for bad in ("", "___", "---", "!!!"):
        with pytest.raises(ValueError, match="DNS-1123"):
            _dns1123_label(bad)


def test_cpo_e2e_bench_actor_name_segments_are_dns1123_labels() -> None:
    """Every X-Actor-Name segment across all 4 benchmark modes must be a valid DNS-1123 label."""
    dns1123_re = re.compile(r"^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$")
    seen_requests: list[tuple[str, str, str]] = []
    state: dict[str, Any] = {
        "config": {"plane_a_enabled": False, "plane_b_enabled": False},
        "metrics": {
            "direct_sync_requests": 0,
            "actor_suspends_triggered": 0,
            "actor_prewarms_triggered": 0,
            "replay_hits": 0,
            "kv_offloads_triggered": 0,
            "kv_prefetches_triggered": 0,
            "response_plane_b_triggers": 0,
        },
        "store": {},
    }

    class StrictDNS1123Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send(self, code: int, body: dict[str, Any], extra_headers: dict[str, str] | None = None) -> None:
            raw = json.dumps(body).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            if extra_headers:
                for k, v in extra_headers.items():
                    self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            if self.path == "/healthz":
                self._send(200, {"ok": True})
            elif self.path == "/v1alpha/config":
                self._send(200, state["config"])
            elif self.path == "/v1alpha/metrics":
                self._send(200, state["metrics"])
            else:
                self._send(404, {"error": "not found"})

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
            body = json.loads(raw)
            if self.path == "/v1alpha/config":
                state["config"].update(body)
                self._send(200, state["config"])
                return
            if self.path == "/v1/chat/completions":
                actor = self.headers.get("X-Actor-Name", "")
                sess = self.headers.get("X-Session-Id", "")
                agent_sess = self.headers.get("X-Agent-Session-Id", "")
                seen_requests.append((actor, sess, agent_sess))
                segments = actor.split("/")
                if len(segments) not in (1, 2) or not all(dns1123_re.fullmatch(s) for s in segments):
                    self._send(400, {"error": f"invalid target actor {actor!r}: segments must be valid DNS-1123 labels"})
                    return
                call_id = self.headers.get("X-Agent-Call-Id", "")
                store_key = (actor, call_id)
                if store_key in state["store"]:
                    state["metrics"]["replay_hits"] += 1
                    self._send(200, state["store"][store_key], extra_headers={"X-CPO-Replay-Hit": "true"})
                    return
                resp = {"id": call_id, "choices": [{"message": {"role": "assistant", "content": "ok"}}]}
                if state["config"].get("plane_a_enabled"):
                    state["store"][store_key] = resp
                    self._send(503, {"status": "suspended"}, extra_headers={"X-CPO-Suspended": "true"})
                    return
                self._send(200, resp)
                return
            self._send(404, {"error": "not found"})

    server = HTTPServer(("127.0.0.1", 0), StrictDNS1123Handler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        res_plain = run_live_cpo_benchmark(
            cpo_url=f"http://127.0.0.1:{port}",
            cpo_admin_url=f"http://127.0.0.1:{port}",
            rounds_per_run=1,
            repeats=1,
            wake_retry_delay_ms=1.0,
        )
        res_ns = run_live_cpo_benchmark(
            cpo_url=f"http://127.0.0.1:{port}",
            cpo_admin_url=f"http://127.0.0.1:{port}",
            rounds_per_run=1,
            repeats=1,
            wake_retry_delay_ms=1.0,
            atespace="agent-hermes-interactive",
        )
    finally:
        server.shutdown()
        server.server_close()

    expected_modes = ("baseline", "plane_a_actor_only", "plane_b_kv_only", "combined_cross_plane")
    assert tuple(BENCH_MODES.keys()) == expected_modes
    for res in (res_plain, res_ns):
        for mode_name in expected_modes:
            assert res["modes"][mode_name]["total_errors"] == 0, f"{mode_name} had errors"

    # 2 modes without suspend (1 req each) + 2 plane_a modes (initial 503 + replay 200 = 2 reqs each) = 6 reqs per run
    assert len(seen_requests) == 12
    plain_actors = {actor for actor, _, _ in seen_requests[:6]}
    ns_actors = {actor for actor, _, _ in seen_requests[6:]}
    assert plain_actors == {
        "actor-bench-baseline-r0",
        "actor-bench-plane-a-actor-only-r0",
        "actor-bench-plane-b-kv-only-r0",
        "actor-bench-combined-cross-plane-r0",
    }
    assert ns_actors == {
        f"agent-hermes-interactive/{a}" for a in plain_actors
    }
    for actor, sess, agent_sess in seen_requests:
        assert "_" not in actor
        assert "_" not in sess
        assert "_" not in agent_sess
        for segment in actor.split("/"):
            assert dns1123_re.fullmatch(segment), f"invalid DNS-1123 actor segment: {segment!r}"
        assert dns1123_re.fullmatch(sess), f"invalid DNS-1123 session id: {sess!r}"
        assert agent_sess == sess

    with pytest.raises(ValueError, match="DNS-1123"):
        run_live_cpo_benchmark(f"http://127.0.0.1:{port}", atespace="bad_atespace")
    with pytest.raises(ValueError, match="DNS-1123"):
        run_single_turn(f"http://127.0.0.1:{port}", "s1", "agent-hermes/actor_bad", "c1", "hi")


def test_plane_a_threshold_equality_matches_xplane_policy() -> None:
    # Aligned with xplane pkg/policy/policy.go:864: suspend when estimate >= threshold.
    _, _, did_sus_eq, _, _ = _simulate_plane_a_round(
        t_llm_ms=1000.0,
        t_suspend_ms=64.0,
        t_wake_ms=293.0,
        mode="predictor_mean",
        e_llm_decision_ms=500.0,
        e_llm_prewarm_ms=500.0,
        suspend_threshold_ms=500.0,
    )
    assert did_sus_eq is True

    _, _, did_sus_below, _, _ = _simulate_plane_a_round(
        t_llm_ms=1000.0,
        t_suspend_ms=64.0,
        t_wake_ms=293.0,
        mode="predictor_mean",
        e_llm_decision_ms=499.99,
        e_llm_prewarm_ms=499.99,
        suspend_threshold_ms=500.0,
    )
    assert did_sus_below is False


def test_router_proxy_staleness_check(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    src_dir = repo / "router-plugin"
    src_dir.mkdir(parents=True)
    go_mod = repo / "go.mod"
    go_mod.write_text("module test\n", encoding="utf-8")
    go_src = src_dir / "tracelab.go"
    go_src.write_text("package routerplugin\n", encoding="utf-8")
    bin_path = src_dir / "router-predictor-proxy"

    # Missing binary -> must rebuild
    assert _router_proxy_needs_rebuild(bin_path, repo_root=repo) is True

    bin_path.write_bytes(b"#!/bin/sh\n")
    bin_path.chmod(0o755)
    # Set binary newer than sources -> no rebuild
    os.utime(go_mod, (1_000_000, 1_000_000))
    os.utime(go_src, (1_000_000, 1_000_000))
    os.utime(bin_path, (2_000_000, 2_000_000))
    assert _router_proxy_needs_rebuild(bin_path, repo_root=repo) is False

    # Touch Go source newer than binary -> must rebuild
    os.utime(go_src, (3_000_000, 3_000_000))
    assert _router_proxy_needs_rebuild(bin_path, repo_root=repo) is True


def test_extract_go_vcs_metadata_fails_hard_on_missing_binary(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        extract_go_vcs_metadata(tmp_path / "does-not-exist")
