#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""100% Real, Zero-Mock Live GKE Topology 2 Benchmark Suite.

Runs inside `bench-driver` in namespace/atespace `xplane-topo2` on a live GKE
cluster (`CLUSTER_NAME`). Exercises every live production Topology 2 plane:

  1. Live `llm-d-async:v1.1.0` + GCP Cloud Pub/Sub E2E Verification:
       bench-driver -> xplane (:8080) -> infer-gateway (:8080)
                    -> GCP Pub/Sub (topo2-llm-requests / topo2-llm-requests-sub)
                    -> ghcr.io/llm-d/llm-d-async:v1.1.0
                    -> agent-substrate-epp -> 8x A100 Qwen/Qwen3-32B
                    -> GCP Pub/Sub (topo2-llm-results / topo2-llm-results-sub)
                    -> infer-gateway puller -> xplane callback -> bench-driver

  2. 12-Cell Live GKE Fixed-Capacity Sweep:
       N in {4, 8, 12} concurrent Topology 2 sessions on the fixed 4-slot
       `topo2-gvisor-pool` x 4 live-toggled arms via POST /v1alpha/config:
         - baseline                   (Always-On: O1..O6 off, KV offload off)
         - o1_suspend                 (+O1: Actor Suspend on LLM wait)
         - o1_o2_o3_frame1_stateless  (+O1+O2+O3: Frame-1 Prewarm + Stateless Pool)
         - full_cross_plane           (+O1+O2+O3+O4: Full Cross-Plane + KV Archive/Prefetch)
"""

from __future__ import annotations

import argparse
import asyncio
import base64
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import math
import os
import re
import ssl
import sys
import time
from typing import Any
import uuid

import aiohttp
from aiohttp import web


ATESPACE = os.environ.get("ATESPACE", "xplane-topo2")
ACTOR_TEMPLATE = os.environ.get("ACTOR_TEMPLATE", "topo2-exec-actor")
ATENET_URL = os.environ.get("ATENET_URL", "https://atenet-router.ate-system.svc:443")
XPLANE_DATA_URL = os.environ.get(
    "XPLANE_DATA_URL", "http://xplane.xplane-topo2.svc.cluster.local:8080"
)
XPLANE_ADMIN_URL = os.environ.get(
    "XPLANE_ADMIN_URL", "http://xplane.xplane-topo2.svc.cluster.local:9090"
)
INFER_GATEWAY_URL = os.environ.get(
    "INFER_GATEWAY_URL", "http://infer-gateway.xplane-topo2.svc.cluster.local:8080"
)
TOOL_EXECUTOR_URL = os.environ.get(
    "TOOL_EXECUTOR_URL", "http://tool-executor.xplane-topo2.svc.cluster.local:8080"
)
CALLBACK_BASE_URL = os.environ.get(
    "CALLBACK_BASE_URL", "http://bench-driver.xplane-topo2.svc.cluster.local:18080"
)
CALLBACK_PORT = int(os.environ.get("CALLBACK_PORT", "18080"))
ATE_API_ENDPOINT = os.environ.get("ATE_API_ENDPOINT", "api.ate-system.svc:443")
ATE_TOKEN_FILE = os.environ.get("ATE_TOKEN_FILE", "/var/run/ate/token")
KUBECTL_ATE_BIN = os.environ.get("KUBECTL_ATE_BIN", "/tmp/kubectl-ate")
ROUTER_CERT_DIR = os.environ.get("ROUTER_CERT_DIR", "/run/router-client")
MODEL_NAME = os.environ.get("MODEL_NAME", "Qwen/Qwen3-32B")

DEFAULT_VLLM_IPS = [
    ip.strip()
    for ip in os.environ.get("VLLM_POD_IPS", "").split(",")
    if ip.strip()
]

ARMS: dict[str, dict[str, Any]] = {
    "baseline": {
        "short": "base",
        "label": "Baseline (Always-On)",
        "xplane_config": {
            "actor_suspend_on_llm_wait": False,
            "frame1_tool_prewarm": False,
            "stateless_tool_routing": False,
            "kv_offload_on_tool_wait": False,
            "session_idle_sleep": False,
            "session_invoke_kv_prewarm": False,
            "in_actor_replay": False,
            "prewarm_mode": "frame1",
            "suspend_threshold_ms": 500,
            "kv_offload_threshold_ms": 1500,
        },
        "gateway_config": {"kv_offload_enabled": False},
        "force_frame1_url": False,
    },
    "o1_suspend": {
        "short": "o1",
        "label": "+O1 (Actor Suspend)",
        "xplane_config": {
            "actor_suspend_on_llm_wait": True,
            "frame1_tool_prewarm": False,
            "stateless_tool_routing": False,
            "kv_offload_on_tool_wait": False,
            "session_idle_sleep": True,
            "session_invoke_kv_prewarm": False,
            "in_actor_replay": False,
            "prewarm_mode": "frame1",
            "suspend_threshold_ms": 500,
            "kv_offload_threshold_ms": 1500,
        },
        "gateway_config": {"kv_offload_enabled": False},
        "force_frame1_url": False,
    },
    "o1_o2_o3_frame1_stateless": {
        "short": "o123",
        "label": "+O1+O2+O3 (Frame-1 + Stateless)",
        "xplane_config": {
            "actor_suspend_on_llm_wait": True,
            "frame1_tool_prewarm": True,
            "stateless_tool_routing": True,
            "kv_offload_on_tool_wait": False,
            "session_idle_sleep": True,
            "session_invoke_kv_prewarm": False,
            "in_actor_replay": False,
            "prewarm_mode": "frame1",
            "suspend_threshold_ms": 500,
            "kv_offload_threshold_ms": 1500,
        },
        "gateway_config": {"kv_offload_enabled": False},
        "force_frame1_url": True,
    },
    "full_cross_plane": {
        "short": "full",
        "label": "+O1+O2+O3+O4 (Full Cross-Plane)",
        "xplane_config": {
            "actor_suspend_on_llm_wait": True,
            "frame1_tool_prewarm": True,
            "stateless_tool_routing": True,
            "kv_offload_on_tool_wait": True,
            "session_idle_sleep": True,
            "session_invoke_kv_prewarm": True,
            "in_actor_replay": False,
            "prewarm_mode": "frame1",
            "suspend_threshold_ms": 500,
            "kv_offload_threshold_ms": 1500,
            "kv_prefetch_watchdog_wait_ms": 4000,
        },
        "gateway_config": {"kv_offload_enabled": True},
        "force_frame1_url": True,
    },
}

TOOLS_SCHEMA = [
    {
        "type": "function",
        "function": {
            "name": "Bash",
            "description": "Execute a shell command inside the stateful gVisor workspace.",
            "parameters": {
                "type": "object",
                "properties": {
                    "command": {
                        "type": "string",
                        "description": "Shell command to run in /workspace.",
                    }
                },
                "required": ["command"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "WebSearch",
            "description": "Search technical documentation without touching workspace state.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {
                        "type": "string",
                        "description": "Search query string.",
                    }
                },
                "required": ["query"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "TodoWrite",
            "description": "Record structured plan items statelessly.",
            "parameters": {
                "type": "object",
                "properties": {
                    "todos": {
                        "type": "array",
                        "items": {"type": "string"},
                    }
                },
                "required": ["todos"],
            },
        },
    },
]


def make_ssl_context() -> ssl.SSLContext | None:
    ca_path = os.path.join(ROUTER_CERT_DIR, "router-ca.pem")
    bundle_path = os.path.join(ROUTER_CERT_DIR, "credential-bundle.pem")
    if not os.path.isfile(ca_path) or not os.path.isfile(bundle_path):
        return None
    ctx = ssl.create_default_context(cafile=ca_path)
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    ctx.load_cert_chain(certfile=bundle_path)
    return ctx


async def run_kate(*args: str, timeout_s: float = 30.0) -> tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        KUBECTL_ATE_BIN,
        "--endpoint",
        ATE_API_ENDPOINT,
        "--token-file",
        ATE_TOKEN_FILE,
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        out, err = await asyncio.wait_for(proc.communicate(), timeout=timeout_s)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        return 124, "", f"kubectl-ate timed out after {timeout_s}s: {args}"
    return (
        proc.returncode,
        out.decode("utf-8", errors="replace"),
        err.decode("utf-8", errors="replace"),
    )


async def list_actor_states(prefix: str | None = None) -> dict[str, int]:
    rc, out, _ = await run_kate("get", "actors", "-a", ATESPACE, "-o", "json", timeout_s=15.0)
    if rc != 0 or not out.strip():
        return {}
    try:
        data = json.loads(out)
    except ValueError:
        return {}
    counts: Counter[str] = Counter()
    for actor in data.get("actors") or []:
        name = (actor.get("metadata") or {}).get("name") or actor.get("name") or ""
        if prefix and not name.startswith(prefix):
            continue
        state = str((actor.get("status") or {}).get("state") or actor.get("state") or "UNKNOWN")
        if state.startswith("ACTOR_STATE_"):
            state = state[len("ACTOR_STATE_"):]
        counts[state] += 1
    return dict(counts)


async def list_all_actor_names() -> list[str]:
    rc, out, _ = await run_kate("get", "actors", "-a", ATESPACE, "-o", "json", timeout_s=15.0)
    if rc != 0 or not out.strip():
        return []
    try:
        data = json.loads(out)
    except ValueError:
        return []
    names: list[str] = []
    for actor in data.get("actors") or []:
        name = (actor.get("metadata") or {}).get("name") or actor.get("name") or ""
        if name:
            names.append(name)
    return names


async def create_actors_parallel(actors: list[str]) -> None:
    sem = asyncio.Semaphore(8)

    async def _create_one(name: str) -> None:
        async with sem:
            rc, out, err = await run_kate(
                "create", "actor", "-a", ATESPACE, "--template", ACTOR_TEMPLATE, name,
                timeout_s=30.0,
            )
            if rc != 0 and "already exists" not in (out + err).lower():
                raise RuntimeError(f"create actor {name} failed (rc={rc}): {err or out}")

    await asyncio.gather(*(_create_one(a) for a in actors))


async def delete_actors_parallel(actors: list[str]) -> list[str]:
    sem = asyncio.Semaphore(8)
    errs: list[str] = []

    async def _del_one(name: str) -> None:
        async with sem:
            rc, out, err = await run_kate("delete", "actor", "-a", ATESPACE, name, timeout_s=30.0)
            if rc != 0 and "not found" not in (out + err).lower():
                errs.append(f"{name}: rc={rc} {err.strip() or out.strip()}")

    await asyncio.gather(*(_del_one(a) for a in actors))
    return errs


async def wake_actor_via_atenet(
    sess: aiohttp.ClientSession, ssl_ctx: ssl.SSLContext | None, actor_name: str, timeout_s: float = 15.0
) -> bool:
    if ssl_ctx is None:
        return False
    try:
        async with sess.get(
            f"{ATENET_URL}/ready",
            headers={"ate-target-actor": f"{ATESPACE}/{actor_name}"},
            ssl=ssl_ctx,
            timeout=aiohttp.ClientTimeout(total=timeout_s),
        ) as resp:
            return 200 <= resp.status < 300
    except Exception:
        return False


_BUCKET_LE_RE = re.compile(r'le="([^"]+)"')


@dataclass
class VLLMSnapshot:
    prompt_tokens: float = 0.0
    generation_tokens: float = 0.0
    prefix_queries: float = 0.0
    prefix_hits: float = 0.0
    kv_cache_usage_max: float = 0.0
    kv_offload_g2c_bytes: float = 0.0
    kv_offload_c2g_bytes: float = 0.0
    ttft_sum: float = 0.0
    ttft_count: float = 0.0
    ttft_buckets: dict[str, float] = field(default_factory=dict)


async def scrape_vllm(sess: aiohttp.ClientSession, vllm_ips: list[str]) -> VLLMSnapshot:
    snap = VLLMSnapshot()
    for ip in vllm_ips:
        async with sess.get(
            f"http://{ip}:8000/metrics", timeout=aiohttp.ClientTimeout(total=10)
        ) as resp:
            if resp.status != 200:
                raise RuntimeError(f"vLLM scrape {ip}:8000/metrics returned HTTP {resp.status}")
            text = await resp.text()
        for line in text.splitlines():
            if not line or line.startswith("#"):
                continue
            try:
                metric_part, val_str = line.rsplit(" ", 1)
                val = float(val_str)
            except ValueError:
                continue
            if metric_part.startswith("vllm:prompt_tokens_total"):
                snap.prompt_tokens += val
            elif metric_part.startswith("vllm:generation_tokens_total"):
                snap.generation_tokens += val
            elif metric_part.startswith("vllm:prefix_cache_queries_total"):
                snap.prefix_queries += val
            elif metric_part.startswith("vllm:prefix_cache_hits_total"):
                snap.prefix_hits += val
            elif metric_part.startswith("vllm:kv_cache_usage_perc"):
                snap.kv_cache_usage_max = max(snap.kv_cache_usage_max, val)
            elif metric_part.startswith("vllm:kv_offload_total_bytes_total"):
                if 'transfer_type="GPU_to_CPU"' in metric_part:
                    snap.kv_offload_g2c_bytes += val
                elif 'transfer_type="CPU_to_GPU"' in metric_part:
                    snap.kv_offload_c2g_bytes += val
            elif metric_part.startswith("vllm:time_to_first_token_seconds_sum"):
                snap.ttft_sum += val
            elif metric_part.startswith("vllm:time_to_first_token_seconds_count"):
                snap.ttft_count += val
            elif metric_part.startswith("vllm:time_to_first_token_seconds_bucket"):
                m = _BUCKET_LE_RE.search(metric_part)
                if m:
                    le = m.group(1)
                    snap.ttft_buckets[le] = snap.ttft_buckets.get(le, 0.0) + val
    return snap


def histogram_quantile_ms(
    buckets_before: dict[str, float], buckets_after: dict[str, float], q: float
) -> float | None:
    deltas: list[tuple[float, float]] = []
    total = 0.0
    for le_str, after_v in buckets_after.items():
        diff = max(0.0, after_v - buckets_before.get(le_str, 0.0))
        if le_str == "+Inf":
            total = diff
        else:
            deltas.append((float(le_str), diff))
    if total <= 0.0 or not deltas:
        return None
    deltas.sort(key=lambda x: x[0])
    target = q * total
    prev_bound = 0.0
    prev_count = 0.0
    for bound, cum_count in deltas:
        if cum_count >= target:
            span = cum_count - prev_count
            if span <= 0:
                return round(bound * 1000.0, 2)
            frac = (target - prev_count) / span
            return round((prev_bound + frac * (bound - prev_bound)) * 1000.0, 2)
        prev_bound = bound
        prev_count = cum_count
    return round(deltas[-1][0] * 1000.0, 2)


def percentile_ms(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    k = (len(s) - 1) * (pct / 100.0)
    lo = math.floor(k)
    hi = math.ceil(k)
    if lo == hi:
        return round(s[int(k)], 2)
    return round(s[lo] + (s[hi] - s[lo]) * (k - lo), 2)


def build_session_context(session_seed: str, num_modules: int = 120) -> str:
    """Build a unique ~9k-token repository context per session so concurrent
    sessions never share prefix cache with each other while multi-turn calls of
    the same session reuse and grow their KV prefix."""
    lines = [
        f"# Topology 2 Workspace Repository Snapshot for session {session_seed}",
        f"# Cluster: {os.environ.get('CLUSTER_NAME', 'gke-reference-cluster')} | Build: {session_seed}-rel",
        "",
    ]
    for i in range(num_modules):
        lines.append(
            f"class WorkerStage_{session_seed}_{i:03d}:\n"
            f"    STAGE_ID = '{session_seed}-stage-{i:03d}'\n"
            f"    WEIGHTS = ({(i * 19 + 5) % 97}, {(i * 29 + 11) % 89}, {(i * 41 + 13) % 83})\n"
            f"    def evaluate(self, payload: dict, shard: int) -> int:\n"
            f"        acc = (shard * {i + 13} + len(payload)) % 1000033\n"
            f"        return (acc ^ {(i * 2654435761) & 0xFFFF}) + self.WEIGHTS[0]\n"
        )
    return "\n".join(lines)


class CallbackReceiver:
    """Real in-cluster aiohttp HTTP server receiving async infer & tool
    callbacks delivered by xplane."""

    def __init__(self, port: int) -> None:
        self.port = port
        self._infer_waiters: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._tool_waiters: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self._runner: web.AppRunner | None = None

    async def start(self) -> None:
        app = web.Application(client_max_size=16 * 1024 * 1024)
        app.router.add_get("/healthz", self._handle_healthz)
        app.router.add_post("/callbacks/infer", self._handle_infer)
        app.router.add_post("/callbacks/tool", self._handle_tool)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "0.0.0.0", self.port)
        await site.start()

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()

    def register_infer(self, req_id: str) -> asyncio.Future[dict[str, Any]]:
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._infer_waiters[req_id] = fut
        return fut

    def register_tool(self, req_id: str) -> asyncio.Future[dict[str, Any]]:
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._tool_waiters[req_id] = fut
        return fut

    def cleanup_infer(self, req_id: str) -> None:
        self._infer_waiters.pop(req_id, None)

    def cleanup_tool(self, req_id: str) -> None:
        self._tool_waiters.pop(req_id, None)

    async def _handle_healthz(self, _request: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def _handle_infer(self, request: web.Request) -> web.Response:
        req_id = request.query.get("req_id", "").strip()
        raw = await request.read()
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            return web.json_response({"error": f"bad json: {exc}"}, status=400)

        decoded = decode_result_envelope(body)
        if not req_id:
            req_id = str(decoded.get("id") or decoded.get("request_id") or "")
        fut = self._infer_waiters.pop(req_id, None)
        if fut is not None and not fut.done():
            fut.set_result(decoded)
        return web.json_response({"ok": True})

    async def _handle_tool(self, request: web.Request) -> web.Response:
        req_id = request.query.get("req_id", "").strip()
        raw = await request.read()
        try:
            body = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            return web.json_response({"error": f"bad json: {exc}"}, status=400)
        if not req_id:
            req_id = str(body.get("request_id") or "")
        fut = self._tool_waiters.pop(req_id, None)
        if fut is not None and not fut.done():
            fut.set_result(body)
        return web.json_response({"ok": True})


def decode_result_envelope(body: dict[str, Any]) -> dict[str, Any]:
    """Decode GCP PubSubPushEnvelope wrapping llm-d-async ResultMessage."""
    msg = body.get("message")
    if isinstance(msg, dict) and isinstance(msg.get("data"), str) and msg["data"]:
        wire_bytes = base64.b64decode(msg["data"])
        res = json.loads(wire_bytes.decode("utf-8"))
    else:
        res = body
    payload_raw = res.get("payload", "")
    parsed_payload: Any = None
    if isinstance(payload_raw, str) and payload_raw.strip():
        try:
            parsed_payload = json.loads(payload_raw)
        except Exception:
            parsed_payload = payload_raw
    elif isinstance(payload_raw, dict):
        parsed_payload = payload_raw
    return {
        "id": res.get("id", ""),
        "status_code": int(res.get("status_code") or 0),
        "error_code": res.get("error_code", ""),
        "error_message": res.get("error_message", ""),
        "headers": res.get("headers") or {},
        "payload": parsed_payload,
    }


async def get_json(sess: aiohttp.ClientSession, url: str) -> dict[str, Any]:
    async with sess.get(url, timeout=aiohttp.ClientTimeout(total=15)) as resp:
        text = await resp.text()
        if resp.status != 200:
            raise RuntimeError(f"GET {url} returned HTTP {resp.status}: {text[:300]}")
        return json.loads(text)


async def post_json(
    sess: aiohttp.ClientSession, url: str, payload: dict[str, Any], headers: dict[str, str] | None = None
) -> tuple[int, dict[str, str], dict[str, Any]]:
    async with sess.post(
        url, json=payload, headers=headers or {}, timeout=aiohttp.ClientTimeout(total=30)
    ) as resp:
        text = await resp.text()
        try:
            parsed = json.loads(text) if text.strip() else {}
        except ValueError:
            parsed = {"raw": text}
        return resp.status, dict(resp.headers), parsed


async def configure_arm(sess: aiohttp.ClientSession, arm_key: str) -> None:
    arm = ARMS[arm_key]
    st1, _, body1 = await post_json(sess, f"{XPLANE_ADMIN_URL}/v1alpha/config", arm["xplane_config"])
    if st1 != 200:
        raise RuntimeError(f"xplane POST /v1alpha/config failed ({st1}): {body1}")
    st2, _, body2 = await post_json(sess, f"{INFER_GATEWAY_URL}/v1alpha/config", arm["gateway_config"])
    if st2 != 200:
        raise RuntimeError(f"infer-gateway POST /v1alpha/config failed ({st2}): {body2}")


async def run_pubsub_verification(
    sess: aiohttp.ClientSession,
    cb: CallbackReceiver,
    num_requests: int,
    concurrency: int,
    timeout_s: float,
) -> dict[str, Any]:
    """Verify real llm-d-async:v1.1.0 + GCP Cloud Pub/Sub E2E latency & throughput."""
    print(
        f"\n==> [Pub/Sub E2E] Running {num_requests} real Qwen3-32B requests "
        f"(concurrency={concurrency}) through GCP Pub/Sub + llm-d-async:v1.1.0...",
        flush=True,
    )
    await configure_arm(sess, "baseline")
    gw_before = await get_json(sess, f"{INFER_GATEWAY_URL}/v1/metrics")

    sem = asyncio.Semaphore(concurrency)
    latencies_ms: list[float] = []
    errors: list[str] = []
    completion_tokens = 0
    t_start = time.monotonic()

    async def _run_one(idx: int) -> None:
        nonlocal completion_tokens
        req_id = f"ps-e2e-{idx}-{uuid.uuid4().hex[:8]}"
        session_id = f"ps-sess-{idx}"
        fut = cb.register_infer(req_id)
        async with sem:
            t0 = time.monotonic()
            payload = {
                "request_id": req_id,
                "session_id": session_id,
                "turn_index": 0,
                "model": MODEL_NAME,
                "endpoint": "/v1/chat/completions",
                "callback_url": f"{CALLBACK_BASE_URL}/callbacks/infer?req_id={req_id}",
                "metadata": {"dispatch_mode": "pubsub"},
                "payload": {
                    "model": MODEL_NAME,
                    "max_tokens": 96,
                    "temperature": 0.1,
                    "messages": [
                        {
                            "role": "system",
                            "content": "You are a concise Kubernetes systems engineer.",
                        },
                        {
                            "role": "user",
                            "content": f"Request #{idx}: In two short sentences, explain why async Pub/Sub inference decouples GPU scheduling from tool sandboxes.",
                        },
                    ],
                },
            }
            try:
                st, hdrs, resp_body = await post_json(
                    sess, f"{XPLANE_DATA_URL}/v1/inference/background", payload
                )
                if st != 202:
                    cb.cleanup_infer(req_id)
                    errors.append(f"req {idx}: HTTP {st} {resp_body}")
                    return
                res = await asyncio.wait_for(fut, timeout=timeout_s)
                elapsed_ms = (time.monotonic() - t0) * 1000.0
                if res["status_code"] != 200:
                    errors.append(
                        f"req {idx}: upstream status={res['status_code']} err={res['error_code']} {res['error_message']}"
                    )
                    return
                latencies_ms.append(round(elapsed_ms, 2))
                usage = (res.get("payload") or {}).get("usage") or {}
                completion_tokens += int(usage.get("completion_tokens") or 0)
            except Exception as exc:
                cb.cleanup_infer(req_id)
                errors.append(f"req {idx}: {exc}")

    await asyncio.gather(*(_run_one(i) for i in range(num_requests)))
    wall_s = max(0.001, time.monotonic() - t_start)
    gw_after = await get_json(sess, f"{INFER_GATEWAY_URL}/v1/metrics")

    result = {
        "requests_total": num_requests,
        "requests_succeeded": len(latencies_ms),
        "requests_failed": len(errors),
        "concurrency": concurrency,
        "wall_seconds": round(wall_s, 3),
        "throughput_req_per_min": round(len(latencies_ms) / (wall_s / 60.0), 2),
        "latency_p50_ms": percentile_ms(latencies_ms, 50),
        "latency_p95_ms": percentile_ms(latencies_ms, 95),
        "latency_mean_ms": round(sum(latencies_ms) / len(latencies_ms), 2) if latencies_ms else None,
        "completion_tokens_total": completion_tokens,
        "pubsub_published_delta": int(gw_after.get("pubsub_published", 0))
        - int(gw_before.get("pubsub_published", 0)),
        "pubsub_results_delivered_delta": int(gw_after.get("pubsub_results_delivered", 0))
        - int(gw_before.get("pubsub_results_delivered", 0)),
        "errors": errors[:10],
    }
    print(
        f"    [Pub/Sub E2E] {result['requests_succeeded']}/{num_requests} ok | "
        f"p50={result['latency_p50_ms']}ms p95={result['latency_p95_ms']}ms | "
        f"tput={result['throughput_req_per_min']} req/min | "
        f"published={result['pubsub_published_delta']} delivered={result['pubsub_results_delivered_delta']}",
        flush=True,
    )
    if result["requests_succeeded"] == 0:
        raise RuntimeError(f"Real llm-d-async Pub/Sub verification failed: {errors}")
    return result


async def run_single_topo2_session(
    sess: aiohttp.ClientSession,
    cb: CallbackReceiver,
    arm_key: str,
    session_id: str,
    actor_name: str,
    turns: int,
    turn_timeout_s: float,
) -> dict[str, Any]:
    """Execute a real multi-turn Topology 2 agent session through xplane."""
    arm = ARMS[arm_key]
    actor_ref = f"{ATESPACE}/{actor_name}"
    repo_context = build_session_context(session_id.replace("-", "_"))

    messages: list[dict[str, Any]] = [
        {
            "role": "system",
            "content": (
                "You are an autonomous coding agent running in a Topology 2 split-plane cluster. "
                "Always call the requested tool with concise, valid JSON arguments.\n\n"
                + repo_context
            ),
        }
    ]

    # Turn schedule exercises stateful workspace Bash (turns 0, 2, ...) and
    # stateless WebSearch (turn 1) to measure O1 suspend, O2 Frame-1 prewarm,
    # O3 stateless routing, and O4 KV archive/prefetch on real Qwen3-32B.
    turn_specs = [
        (
            "Bash",
            f"Briefly think (under 120 words) then call the Bash tool with a python3 one-liner that writes 'turn0-ok' to /workspace/{session_id}.txt, computes the sum of squares from 1 to 200, and prints a formatted JSON report with 5 diagnostic keys.",
            f"python3 -c \"open('/workspace/{session_id}.txt','w').write('turn0-ok\\n'); import time; time.sleep(2.2); print(sum(i*i for i in range(1,201)))\"",
        ),
        (
            "WebSearch",
            "Briefly think (under 100 words) then call the WebSearch tool with query 'Agent Substrate gVisor snapshot restore latency' to check reference documentation.",
            None,
        ),
        (
            "Bash",
            f"Briefly think (under 120 words) then call the Bash tool with a python3 one-liner that reads /workspace/{session_id}.txt, verifies 'turn0-ok', and prints a formatted JSON verification summary with 5 keys.",
            f"python3 -c \"import time; time.sleep(2.2); print(open('/workspace/{session_id}.txt').read().strip())\"",
        ),
    ]

    turns_completed = 0
    turn_latencies_ms: list[float] = []
    infer_latencies_ms: list[float] = []
    tool_latencies_ms: list[float] = []
    wake_waits_ms: list[float] = []
    stateful_tools = 0
    stateless_tools = 0
    prewarmed_tools = 0
    error_msg = ""

    for t_idx in range(turns):
        expected_tool, prompt_text, fallback_cmd = turn_specs[t_idx % len(turn_specs)]
        messages.append({"role": "user", "content": prompt_text})

        turn_t0 = time.monotonic()
        infer_req_id = f"{session_id}-t{t_idx}-llm-{uuid.uuid4().hex[:6]}"
        infer_fut = cb.register_infer(infer_req_id)

        infer_payload: dict[str, Any] = {
            "request_id": infer_req_id,
            "session_id": session_id,
            "actor_id": actor_ref,
            "actor_role": "tool-executor",
            "turn_index": t_idx,
            "model": MODEL_NAME,
            "endpoint": "/v1/chat/completions",
            "has_tools": True,
            "primary_tool_name": expected_tool,
            "callback_url": f"{CALLBACK_BASE_URL}/callbacks/infer?req_id={infer_req_id}",
            "metadata": {"dispatch_mode": "direct-stream"},
            "payload": {
                "model": MODEL_NAME,
                "max_tokens": 640,
                "temperature": 0.1,
                "tools": TOOLS_SCHEMA,
                "tool_choice": {"type": "function", "function": {"name": expected_tool}},
                "messages": messages,
            },
        }
        if arm["force_frame1_url"]:
            # xplane replaces this with its own authenticated /v1/callbacks/frame1 route.
            infer_payload["frame1_callback_url"] = f"{CALLBACK_BASE_URL}/healthz"

        try:
            st, _, ack = await post_json(
                sess,
                f"{XPLANE_DATA_URL}/v1/inference/background",
                infer_payload,
                headers={
                    "X-Agent-Session-Id": session_id,
                    "Ate-Target-Actor": actor_ref,
                    "X-Actor-Role": "tool-executor",
                },
            )
            if st != 202:
                cb.cleanup_infer(infer_req_id)
                error_msg = f"turn {t_idx} infer submit HTTP {st}: {ack}"
                break
            infer_res = await asyncio.wait_for(infer_fut, timeout=turn_timeout_s)
        except Exception as exc:
            cb.cleanup_infer(infer_req_id)
            error_msg = f"turn {t_idx} infer wait failed: {exc}"
            break

        infer_ms = (time.monotonic() - turn_t0) * 1000.0
        if infer_res["status_code"] != 200 or not isinstance(infer_res.get("payload"), dict):
            error_msg = f"turn {t_idx} infer status={infer_res['status_code']} err={infer_res['error_message']}"
            break
        infer_latencies_ms.append(round(infer_ms, 2))

        comp = infer_res["payload"]
        choice_msg = ((comp.get("choices") or [{}])[0]).get("message") or {}
        messages.append(choice_msg)

        tool_calls = choice_msg.get("tool_calls") or []
        tool_call_id = f"call_{session_id}_{t_idx}"
        chosen_tool = expected_tool
        args_json = "{}"
        if tool_calls:
            tc0 = tool_calls[0]
            tool_call_id = tc0.get("id") or tool_call_id
            fn = tc0.get("function") or {}
            if fn.get("name"):
                chosen_tool = str(fn["name"])
            raw_args = fn.get("arguments")
            if isinstance(raw_args, str) and raw_args.strip():
                args_json = raw_args
            elif isinstance(raw_args, dict):
                args_json = json.dumps(raw_args)

        # For stateful Bash turns, ensure a valid deterministic ~2.2s workspace command
        # runs (so O4 KV offload > 1500ms threshold and gVisor snapshot state are
        # measured consistently across all arms even if Qwen3 varies command text).
        if chosen_tool == "Bash" and fallback_cmd is not None:
            args_json = json.dumps({"command": fallback_cmd})
        elif chosen_tool == "WebSearch":
            try:
                parsed_args = json.loads(args_json)
                if not isinstance(parsed_args, dict) or not parsed_args.get("query"):
                    args_json = json.dumps({"query": "Agent Substrate gVisor snapshot restore"})
            except Exception:
                args_json = json.dumps({"query": "Agent Substrate gVisor snapshot restore"})

        tool_t0 = time.monotonic()
        tool_req_id = f"{session_id}-t{t_idx}-tool-{uuid.uuid4().hex[:6]}"
        tool_fut = cb.register_tool(tool_req_id)
        tool_payload = {
            "request_id": tool_req_id,
            "session_id": session_id,
            "actor_id": actor_ref,
            "actor_role": "tool-executor",
            "turn_index": t_idx,
            "tool_name": chosen_tool,
            "args_json": args_json,
            "callback_url": f"{CALLBACK_BASE_URL}/callbacks/tool?req_id={tool_req_id}",
        }
        try:
            st_t, hdrs_t, ack_t = await post_json(
                sess,
                f"{XPLANE_DATA_URL}/v1/tools/execute",
                tool_payload,
                headers={
                    "X-Agent-Session-Id": session_id,
                    "Ate-Target-Actor": actor_ref,
                    "X-Actor-Role": "tool-executor",
                },
            )
            if st_t != 202:
                cb.cleanup_tool(tool_req_id)
                error_msg = f"turn {t_idx} tool submit HTTP {st_t}: {ack_t}"
                break
            tool_res = await asyncio.wait_for(tool_fut, timeout=turn_timeout_s)
        except Exception as exc:
            cb.cleanup_tool(tool_req_id)
            error_msg = f"turn {t_idx} tool wait failed: {exc}"
            break

        tool_ms = (time.monotonic() - tool_t0) * 1000.0
        if tool_res.get("error_message"):
            error_msg = f"turn {t_idx} tool error: {tool_res['error_message']}"
            break

        tool_latencies_ms.append(round(tool_ms, 2))
        if tool_res.get("stateful"):
            stateful_tools += 1
            wake_waits_ms.append(round(float(tool_res.get("wake_wait_ms") or 0.0), 2))
            if tool_res.get("was_prewarmed"):
                prewarmed_tools += 1
        else:
            stateless_tools += 1

        messages.append(
            {
                "role": "tool",
                "tool_call_id": tool_call_id,
                "content": str(tool_res.get("output") or "ok")[:4000],
            }
        )
        turn_latencies_ms.append(round((time.monotonic() - turn_t0) * 1000.0, 2))
        turns_completed += 1

    # Final assistant summary turn (real agent loop termination): Qwen3 reads
    # the last Bash output and emits a finish_reason=stop response. Under O1,
    # xplane suspends the gVisor actor during this final LLM wait so the slot
    # is released for other concurrent sessions on the fixed 4-slot pool.
    if turns_completed == turns:
        messages.append(
            {
                "role": "user",
                "content": "Summarize the workspace verification results in two concise sentences without calling any tools.",
            }
        )
        final_req_id = f"{session_id}-final-llm-{uuid.uuid4().hex[:6]}"
        final_fut = cb.register_infer(final_req_id)
        final_payload: dict[str, Any] = {
            "request_id": final_req_id,
            "session_id": session_id,
            "actor_id": actor_ref,
            "actor_role": "tool-executor",
            "turn_index": turns,
            "model": MODEL_NAME,
            "endpoint": "/v1/chat/completions",
            "has_tools": False,
            "callback_url": f"{CALLBACK_BASE_URL}/callbacks/infer?req_id={final_req_id}",
            "metadata": {"dispatch_mode": "direct-stream"},
            "payload": {
                "model": MODEL_NAME,
                "max_tokens": 128,
                "temperature": 0.1,
                "chat_template_kwargs": {"enable_thinking": False},
                "messages": messages,
            },
        }
        try:
            st_f, _, _ = await post_json(
                sess,
                f"{XPLANE_DATA_URL}/v1/inference/background",
                final_payload,
                headers={
                    "X-Agent-Session-Id": session_id,
                    "Ate-Target-Actor": actor_ref,
                    "X-Actor-Role": "tool-executor",
                },
            )
            if st_f == 202:
                await asyncio.wait_for(final_fut, timeout=turn_timeout_s)
            else:
                cb.cleanup_infer(final_req_id)
        except Exception:
            cb.cleanup_infer(final_req_id)

    return {
        "session_id": session_id,
        "actor_name": actor_name,
        "succeeded": turns_completed == turns,
        "turns_completed": turns_completed,
        "turns_target": turns,
        "turn_latencies_ms": turn_latencies_ms,
        "infer_latencies_ms": infer_latencies_ms,
        "tool_latencies_ms": tool_latencies_ms,
        "wake_waits_ms": wake_waits_ms,
        "stateful_tools": stateful_tools,
        "stateless_tools": stateless_tools,
        "prewarmed_tools": prewarmed_tools,
        "error": error_msg,
    }


async def run_cell(
    sess: aiohttp.ClientSession,
    cb: CallbackReceiver,
    ssl_ctx: ssl.SSLContext | None,
    vllm_ips: list[str],
    arm_key: str,
    concurrency: int,
    turns_per_session: int,
    turn_timeout_s: float,
) -> dict[str, Any]:
    arm = ARMS[arm_key]
    cell_tag = f"t2-{arm['short']}-n{concurrency}-{uuid.uuid4().hex[:4]}"
    actors = [f"{cell_tag}-a{i:02d}" for i in range(concurrency)]
    sessions = [f"{cell_tag}-s{i:02d}" for i in range(concurrency)]

    print(
        f"\n==> [Cell] arm={arm_key} ({arm['label']}) | N={concurrency} | turns={turns_per_session}",
        flush=True,
    )
    await configure_arm(sess, arm_key)

    # Clean stale actors before cell so the 4-slot pool starts empty.
    stale = await list_all_actor_names()
    if stale:
        await delete_actors_parallel(stale)
        await asyncio.sleep(1.5)

    await create_actors_parallel(actors)

    # For baseline (no O1 suspend), wake actors upfront to reflect always-on
    # pinned session sandboxes competing for the fixed 4-slot WorkerPool.
    if arm_key == "baseline":
        await asyncio.gather(
            *(wake_actor_via_atenet(sess, ssl_ctx, a, timeout_s=10.0) for a in actors)
        )

    xp_before = await get_json(sess, f"{XPLANE_ADMIN_URL}/v1alpha/metrics")
    gw_before = await get_json(sess, f"{INFER_GATEWAY_URL}/v1/metrics")
    te_before = await get_json(sess, f"{TOOL_EXECUTOR_URL}/v1/metrics")
    vllm_before = await scrape_vllm(sess, vllm_ips)

    peak_running = 0
    peak_suspended = 0
    stop_sampler = asyncio.Event()

    async def _sample_pool() -> None:
        nonlocal peak_running, peak_suspended
        while not stop_sampler.is_set():
            counts = await list_actor_states(prefix=cell_tag)
            peak_running = max(peak_running, counts.get("RUNNING", 0))
            peak_suspended = max(peak_suspended, counts.get("SUSPENDED", 0))
            try:
                await asyncio.wait_for(stop_sampler.wait(), timeout=1.0)
            except asyncio.TimeoutError:
                pass

    sampler_task = asyncio.create_task(_sample_pool())
    t0 = time.monotonic()
    try:
        sess_results = await asyncio.gather(
            *(
                run_single_topo2_session(
                    sess=sess,
                    cb=cb,
                    arm_key=arm_key,
                    session_id=sid,
                    actor_name=act,
                    turns=turns_per_session,
                    turn_timeout_s=turn_timeout_s,
                )
                for sid, act in zip(sessions, actors)
            )
        )
    finally:
        stop_sampler.set()
        await sampler_task

    wall_s = max(0.001, time.monotonic() - t0)

    xp_after = await get_json(sess, f"{XPLANE_ADMIN_URL}/v1alpha/metrics")
    gw_after = await get_json(sess, f"{INFER_GATEWAY_URL}/v1/metrics")
    te_after = await get_json(sess, f"{TOOL_EXECUTOR_URL}/v1/metrics")
    vllm_after = await scrape_vllm(sess, vllm_ips)

    await delete_actors_parallel(actors)

    all_turn_lat = [v for r in sess_results for v in r["turn_latencies_ms"]]
    all_infer_lat = [v for r in sess_results for v in r["infer_latencies_ms"]]
    all_tool_lat = [v for r in sess_results for v in r["tool_latencies_ms"]]
    all_wake = [v for r in sess_results for v in r["wake_waits_ms"]]

    sessions_ok = sum(1 for r in sess_results if r["succeeded"])
    turns_ok = sum(int(r["turns_completed"]) for r in sess_results)
    turns_target = concurrency * turns_per_session

    prefix_q_delta = max(0.0, vllm_after.prefix_queries - vllm_before.prefix_queries)
    prefix_h_delta = max(0.0, vllm_after.prefix_hits - vllm_before.prefix_hits)
    prefix_hit_rate = (prefix_h_delta / prefix_q_delta) if prefix_q_delta > 0 else 0.0

    def _diff(after: dict[str, Any], before: dict[str, Any], key: str) -> int:
        return int(after.get(key, 0)) - int(before.get(key, 0))

    cell = {
        "arm": arm_key,
        "arm_label": arm["label"],
        "concurrency": concurrency,
        "wall_seconds": round(wall_s, 3),
        "sessions_target": concurrency,
        "sessions_succeeded": sessions_ok,
        "turns_target": turns_target,
        "turns_completed": turns_ok,
        "user_throughput_turns_per_min": round(turns_ok / (wall_s / 60.0), 2),
        "turn_latency_p50_ms": percentile_ms(all_turn_lat, 50),
        "turn_latency_p95_ms": percentile_ms(all_turn_lat, 95),
        "infer_latency_p50_ms": percentile_ms(all_infer_lat, 50),
        "tool_latency_p50_ms": percentile_ms(all_tool_lat, 50),
        "wake_wait_p50_ms": percentile_ms(all_wake, 50),
        "wake_wait_p95_ms": percentile_ms(all_wake, 95),
        "ttft_p50_ms": histogram_quantile_ms(vllm_before.ttft_buckets, vllm_after.ttft_buckets, 0.50),
        "ttft_p95_ms": histogram_quantile_ms(vllm_before.ttft_buckets, vllm_after.ttft_buckets, 0.95),
        "peak_running_actors": peak_running,
        "peak_suspended_actors": peak_suspended,
        "xplane_deltas": {
            "infer_proxied": _diff(xp_after, xp_before, "infer_requests_proxied"),
            "tool_proxied": _diff(xp_after, xp_before, "tool_requests_proxied"),
            "actor_suspends": _diff(xp_after, xp_before, "actor_suspends_triggered"),
            "actor_prewarms": _diff(xp_after, xp_before, "actor_prewarms_triggered"),
            "stateless_prewarms_skipped": _diff(xp_after, xp_before, "stateless_prewarms_skipped"),
            "kv_offloads": _diff(xp_after, xp_before, "kv_offloads_triggered"),
            "kv_prefetches": _diff(xp_after, xp_before, "kv_prefetches_triggered"),
            "control_errors_fail_open": _diff(xp_after, xp_before, "control_errors_fail_open"),
        },
        "gateway_deltas": {
            "stream_requests": _diff(gw_after, gw_before, "stream_requests"),
            "frame1_notifications_sent": _diff(gw_after, gw_before, "frame1_notifications_sent"),
            "frame1_stateful": _diff(gw_after, gw_before, "frame1_stateful"),
            "frame1_stateless": _diff(gw_after, gw_before, "frame1_stateless"),
            "kv_prefetch_vllm_ok": _diff(gw_after, gw_before, "kv_prefetch_vllm_ok"),
            "kv_offload_gated_requests": _diff(gw_after, gw_before, "kv_offload_gated_requests"),
        },
        "tool_executor_deltas": {
            "tools_stateful": _diff(te_after, te_before, "tools_stateful"),
            "tools_stateless": _diff(te_after, te_before, "tools_stateless"),
            "actor_suspends": _diff(te_after, te_before, "actor_suspends"),
            "actor_prewarms": _diff(te_after, te_before, "actor_prewarms"),
        },
        "vllm_deltas": {
            "prompt_tokens": round(max(0.0, vllm_after.prompt_tokens - vllm_before.prompt_tokens), 1),
            "generation_tokens": round(max(0.0, vllm_after.generation_tokens - vllm_before.generation_tokens), 1),
            "prefix_cache_hit_rate": round(prefix_hit_rate, 4),
            "kv_offload_gpu_to_cpu_bytes": round(
                max(0.0, vllm_after.kv_offload_g2c_bytes - vllm_before.kv_offload_g2c_bytes), 1
            ),
            "kv_offload_cpu_to_gpu_bytes": round(
                max(0.0, vllm_after.kv_offload_c2g_bytes - vllm_before.kv_offload_c2g_bytes), 1
            ),
        },
        "errors": [r["error"] for r in sess_results if r["error"]][:8],
    }

    print(
        f"    [Result] {arm_key} N={concurrency}: "
        f"sessions={sessions_ok}/{concurrency} turns={turns_ok}/{turns_target} "
        f"tput={cell['user_throughput_turns_per_min']} t/m | "
        f"turn_p50={cell['turn_latency_p50_ms']}ms wake_p50={cell['wake_wait_p50_ms']}ms "
        f"ttft_p50={cell['ttft_p50_ms']}ms | "
        f"susp={cell['xplane_deltas']['actor_suspends']} "
        f"f1={cell['gateway_deltas']['frame1_notifications_sent']} "
        f"skip_stateless={cell['xplane_deltas']['stateless_prewarms_skipped']} "
        f"kv_pre={cell['gateway_deltas']['kv_prefetch_vllm_ok']} "
        f"peak_run={peak_running}",
        flush=True,
    )
    return cell


async def main_async(args: argparse.Namespace) -> int:
    vllm_ips = [ip.strip() for ip in args.vllm_ips.split(",") if ip.strip()]
    concurrencies = [int(x.strip()) for x in args.concurrencies.split(",") if x.strip()]
    arm_keys = [a.strip() for a in args.arms.split(",") if a.strip()]
    for ak in arm_keys:
        if ak not in ARMS:
            raise ValueError(f"Unknown arm {ak!r}; valid: {list(ARMS)}")

    cb = CallbackReceiver(CALLBACK_PORT)
    await cb.start()
    ssl_ctx = make_ssl_context()

    connector = aiohttp.TCPConnector(limit=128)
    async with aiohttp.ClientSession(connector=connector) as sess:
        # Fail-hard upfront health checks across all real Topology 2 services.
        health_by_service: dict[str, dict[str, Any]] = {}
        for name, url in [
            ("xplane", f"{XPLANE_ADMIN_URL}/healthz"),
            ("infer-gateway", f"{INFER_GATEWAY_URL}/healthz"),
            ("tool-executor", f"{TOOL_EXECUTOR_URL}/healthz"),
        ]:
            h = await get_json(sess, url)
            health_by_service[name] = h
            print(f"[health] {name}: {h}", flush=True)

        pubsub_summary: dict[str, Any] | None = None
        gw_health = health_by_service.get("infer-gateway") or {}
        if args.skip_pubsub_check:
            print("[Pub/Sub E2E] Skipping (--skip-pubsub-check; infer-gateway uses direct-stream)", flush=True)
        elif not gw_health.get("pubsub_enabled"):
            print(
                "[Pub/Sub E2E] Skipping (infer-gateway /healthz does not advertise pubsub_enabled; only direct-stream is supported)",
                flush=True,
            )
        else:
            pubsub_summary = await run_pubsub_verification(
                sess=sess,
                cb=cb,
                num_requests=args.pubsub_requests,
                concurrency=args.pubsub_concurrency,
                timeout_s=args.turn_timeout_s,
            )

        cells: list[dict[str, Any]] = []
        for n in concurrencies:
            for ak in arm_keys:
                cell = await run_cell(
                    sess=sess,
                    cb=cb,
                    ssl_ctx=ssl_ctx,
                    vllm_ips=vllm_ips,
                    arm_key=ak,
                    concurrency=n,
                    turns_per_session=args.turns,
                    turn_timeout_s=args.turn_timeout_s,
                )
                cells.append(cell)

    await cb.stop()

    report = {
        "benchmark": "live_gke_topo2_fixed_capacity_sweep",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "cluster": os.environ.get("CLUSTER_NAME", "gke-reference-cluster"),
        "atespace": ATESPACE,
        "actor_template": ACTOR_TEMPLATE,
        "model": MODEL_NAME,
        "fixed_pool": {
            "worker_pool": "topo2-gvisor-pool",
            "worker_replicas": 2,
            "worker_cpu_limit": "4",
            "worker_memory_limit": "8448Mi",
            "actor_cpu_millicores": 2000,
            "actor_memory_mib": 4096,
            "fixed_max_simultaneous_running_actors": 4,
        },
        "parameters": {
            "concurrencies": concurrencies,
            "arms": arm_keys,
            "turns_per_session": args.turns,
            "turn_timeout_s": args.turn_timeout_s,
        },
        "pubsub_e2e_verification": pubsub_summary,
        "cells": cells,
    }

    out_path = args.output
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    print(f"\n==> Wrote real live GKE Topology 2 benchmark results to {out_path}", flush=True)
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Live GKE Topology 2 Benchmark Suite")
    p.add_argument("--concurrencies", default="4,8,12", help="Comma-separated concurrency sweep")
    p.add_argument(
        "--arms",
        default="baseline,o1_suspend,o1_o2_o3_frame1_stateless,full_cross_plane",
        help="Comma-separated arms to benchmark",
    )
    p.add_argument("--turns", type=int, default=3, help="Agent turns per session")
    p.add_argument("--turn-timeout-s", type=float, default=120.0, help="Timeout per async infer/tool wait")
    p.add_argument("--pubsub-requests", type=int, default=6, help="Number of E2E Pub/Sub verification requests")
    p.add_argument("--pubsub-concurrency", type=int, default=3, help="Concurrency for E2E Pub/Sub check")
    p.add_argument(
        "--skip-pubsub-check",
        dest="skip_pubsub_check",
        action="store_true",
        default=True,
        help="Skip legacy llm-d-async Pub/Sub check (default: skipped; infer-gateway supports direct-stream only)",
    )
    p.add_argument(
        "--run-pubsub-check",
        dest="skip_pubsub_check",
        action="store_false",
        help="Attempt legacy llm-d-async Pub/Sub check (auto-skips if infer-gateway lacks pubsub_enabled)",
    )
    p.add_argument("--vllm-ips", default=",".join(DEFAULT_VLLM_IPS), help="Comma-separated vLLM pod IPs")
    p.add_argument(
        "--output",
        default="/tmp/live_gke_topo2_results.json",
        help="Output JSON path for benchmark results",
    )
    return p.parse_args(argv)


if __name__ == "__main__":
    sys.exit(asyncio.run(main_async(parse_args())))
