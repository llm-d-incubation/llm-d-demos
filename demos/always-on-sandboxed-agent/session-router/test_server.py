# SPDX-License-Identifier: Apache-2.0
"""Tests for headless OpenAI-compatible session-router."""

from __future__ import annotations

import asyncio
import json
import os
import pathlib
import re
import socket
import subprocess
import sys
from typing import Any

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer
import pytest

_ROUTER_DIR = pathlib.Path(__file__).resolve().parent
if str(_ROUTER_DIR) not in sys.path:
    sys.path.insert(0, str(_ROUTER_DIR))

import server as sr  # noqa: E402
import substrate_controller as sc  # noqa: E402
import ax_controller as axc  # noqa: E402


class FakeSubstrateController(sc.SubstrateController):
    """In-memory controller recording lifecycle calls for deterministic tests."""

    def __init__(self, config: sr.RouterConfig, templates: list[str] | None = None) -> None:
        super().__init__(config)
        self.templates = list(templates if templates is not None else ["hermes-interactive", "opencode-interactive"])
        self.list_calls = 0
        self.created: list[tuple[str, str]] = []
        self.egress_applied: list[tuple[str, str]] = []
        self.suspended: list[str] = []

    async def list_actor_templates(self) -> list[str]:
        self.list_calls += 1
        return list(self.templates)

    async def create_actor(self, actor_name: str, *, actor_template: str) -> None:
        self.created.append((actor_name, actor_template))

    async def apply_egress_policy(self, actor_name: str, policy_path: str) -> None:
        if policy_path:
            self.egress_applied.append((actor_name, policy_path))

    async def suspend_actor(self, actor_name: str) -> None:
        self.suspended.append(actor_name)


def test_root_health_and_models_discovery_cache_no_secret_leak() -> None:
    raw_kubectl = json.dumps(
        {
            "items": [
                {
                    "metadata": {"name": "hermes-interactive"},
                    "spec": {"containers": [{"env": [{"name": "API_KEY", "value": "SUPER-SECRET-TOKEN"}]}]},
                },
                {"metadata": {"name": "opencode-interactive"}},
                {"metadata": {"name": "INVALID_UPPER"}},
            ]
        }
    )
    parsed = sc.parse_actor_template_names(raw_kubectl)
    assert parsed == ["hermes-interactive", "opencode-interactive"]

    async def _run() -> None:
        now = [1000.0]
        cfg = sr.RouterConfig(
            atenet_addr="http://127.0.0.1:8087",
            actor_template="hermes-interactive",
            actor_templates=("hermes-interactive", "opencode-interactive"),
            hermes_api_key="test-key",
            template_cache_ttl_seconds=15.0,
            local_demo_mode=False,
        )
        ctrl = FakeSubstrateController(cfg, templates=["opencode-interactive", "hermes-interactive", "unlisted"])
        app = sr.create_app(cfg, controller=ctrl, clock=lambda: now[0], start_background_tasks=False)
        async with TestClient(TestServer(app)) as client:
            r_root = await client.get("/")
            assert r_root.status == 200
            root_body = await r_root.json()
            assert root_body["mode"] == "live"
            assert (await client.get("/healthz")).status == 200
            assert (await client.get("/readyz")).status == 200

            r1 = await client.get("/v1/models")
            assert r1.status == 200
            body1 = await r1.text()
            assert "SUPER-SECRET-TOKEN" not in body1
            data1 = json.loads(body1)
            assert data1["object"] == "list"
            assert [m["id"] for m in data1["data"]] == ["hermes-interactive", "opencode-interactive"]
            assert all(m["owned_by"] == "agent-substrate" for m in data1["data"])
            assert ctrl.list_calls == 1

            # Cached within 15s TTL
            now[0] += 10.0
            r2 = await client.get("/v1/models")
            assert r2.status == 200
            assert ctrl.list_calls == 1

            # Re-discovers after TTL expires
            now[0] += 10.0
            r3 = await client.get("/v1/models")
            assert r3.status == 200
            assert ctrl.list_calls == 2

    asyncio.run(_run())


def test_streaming_chat_completions_tool_progress_translation_and_actor_mapping() -> None:
    captured: list[dict[str, Any]] = []

    async def mock_actor_chat(req: web.Request) -> web.StreamResponse:
        body = await req.json()
        captured.append({"headers": dict(req.headers), "body": body})
        resp = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream; charset=utf-8"})
        await resp.prepare(req)
        frames = [
            'event: agent.tool.progress\ndata: {"tool":"terminal","label":"uname -a","status":"running"}\n\n',
            'event: agent.tool.progress\ndata: {"tool":"terminal","status":"completed","duration_ms":114.2}\n\n',
            'event: hermes.tool.progress\ndata: {"tool":"Read","label":"/workspace/main.go","status":"running"}\n\n',
            'event: hermes.tool.progress\ndata: {"tool":"Read","status":"error","duration_ms":22}\n\n',
            'data: {"id":"cmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"Qwen/Qwen3-32B","choices":[{"index":0,"delta":{"role":"assistant","content":"Linux 6.6"},"finish_reason":null}]}\n\n',
            'data: {"id":"cmpl-1","object":"chat.completion.chunk","created":1700000000,"model":"Qwen/Qwen3-32B","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n',
            'event: agent.turn.trace\ndata: {"turn_server_ms":210.5,"llm_call_count":2}\n\n',
            "data: [DONE]\n\n",
        ]
        for frame in frames:
            await resp.write(frame.encode("utf-8"))
        await resp.write_eof()
        return resp

    async def _run() -> None:
        actor_app = web.Application()
        actor_app.router.add_post("/v1/chat/completions", mock_actor_chat)
        async with TestServer(actor_app) as actor_srv:
            cfg = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                atespace="agent-hermes-interactive",
                actor_template="hermes-interactive",
                egress_policy_path="/etc/session-router/egress-policy.yaml",
                hermes_api_key="secret-hermes-key",
            )
            ctrl = FakeSubstrateController(cfg, templates=["hermes-interactive"])
            app = sr.create_app(cfg, controller=ctrl, start_background_tasks=False)
            chat_id = "owui-chat-550e8400-e29b-41d4-a716-446655440000"
            expected_actor = sr.derive_actor_name(chat_id, "hermes-interactive")

            async with TestClient(TestServer(app)) as client:
                r = await client.post(
                    "/v1/chat/completions",
                    headers={"X-OpenWebUI-Chat-Id": chat_id},
                    json={
                        "model": "hermes-interactive",
                        "messages": [{"role": "user", "content": "Run uname -a"}],
                        "stream": True,
                    },
                )
                assert r.status == 200
                assert "text/event-stream" in r.headers.get("Content-Type", "")
                text = await r.text()

                assert "agent.turn.trace" not in text
                assert "turn_server_ms" not in text
                assert text.strip().endswith("data: [DONE]")

                chunks = [
                    json.loads(line[6:])
                    for line in text.splitlines()
                    if line.startswith("data: ") and line != "data: [DONE]"
                ]
                combined = "".join(c["choices"][0]["delta"].get("content", "") for c in chunks)
                assert "> *Running tool `terminal`: `uname -a`...*" in combined
                assert "> *Tool `terminal` completed (114 ms)*" in combined
                assert "> *Running tool `Read`: `/workspace/main.go`...*" in combined
                assert "> *Tool `Read` failed (22 ms)*" in combined
                assert "Linux 6.6" in combined

                assert ctrl.created == [(expected_actor, "hermes-interactive")]
                assert ctrl.egress_applied == [(expected_actor, "/etc/session-router/egress-policy.yaml")]
                assert len(captured) == 1
                hdrs = captured[0]["headers"]
                assert hdrs["ate-target-actor"] == f"agent-hermes-interactive/{expected_actor}"
                assert hdrs["X-Session-Id"] == chat_id
                assert hdrs["x-llm-d-inference-objective"] == "premium-traffic"
                assert hdrs["Authorization"] == "Bearer secret-hermes-key"
                assert captured[0]["body"]["model"] == "Qwen/Qwen3-32B"

                # Second turn for same chat_id reuses existing actor without recreating
                r2 = await client.post(
                    "/v1/chat/completions",
                    headers={"X-OpenWebUI-Chat-Id": chat_id},
                    json={
                        "model": "hermes-interactive",
                        "messages": [{"role": "user", "content": "Follow up"}],
                        "stream": True,
                    },
                )
                assert r2.status == 200
                await r2.text()
                assert len(ctrl.created) == 1

    asyncio.run(_run())


def test_non_streaming_chat_and_504_503_wake_retries() -> None:
    attempts = [0]

    async def flaky_actor(_req: web.Request) -> web.Response:
        attempts[0] += 1
        if attempts[0] == 1:
            return web.Response(status=504, text="")
        if attempts[0] == 2:
            return web.Response(status=503, text="waking")
        return web.json_response(
            {
                "id": "chatcmpl-ok",
                "object": "chat.completion",
                "created": 1700000000,
                "model": "Qwen/Qwen3-32B",
                "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "awake!"}}],
            }
        )

    async def _run() -> None:
        actor_app = web.Application()
        actor_app.router.add_post("/v1/chat/completions", flaky_actor)
        async with TestServer(actor_app) as actor_srv:
            cfg = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="hermes-interactive",
                local_demo_mode=True,
                wake_retry_attempts=3,
                wake_retry_delay_seconds=0.0,
            )
            app = sr.create_app(cfg, start_background_tasks=False)
            async with TestClient(TestServer(app)) as client:
                r = await client.post(
                    "/v1/chat/completions",
                    headers={"X-Session-Id": "sess-wake01"},
                    json={"model": "hermes-interactive", "messages": [{"role": "user", "content": "hi"}], "stream": False},
                )
                assert r.status == 200
                data = await r.json()
                assert data["choices"][0]["message"]["content"] == "awake!"
                assert attempts[0] == 3

                bad = await client.post(
                    "/v1/chat/completions",
                    headers={"X-OpenWebUI-Chat-Id": "bad id with spaces;rm -rf"},
                    json={"model": "hermes-interactive", "messages": [{"role": "user", "content": "hi"}]},
                )
                assert bad.status == 400

                bad_tpl = await client.post(
                    "/v1/chat/completions",
                    json={"model": "nonexistent-template", "messages": [{"role": "user", "content": "hi"}]},
                )
                assert bad_tpl.status == 400

    asyncio.run(_run())


def test_idle_suspender_suspends_idle_running_actors_only() -> None:
    async def ok_actor(_req: web.Request) -> web.Response:
        return web.json_response(
            {"id": "c1", "object": "chat.completion", "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}}]}
        )

    async def _run() -> None:
        now = [1000.0]
        actor_app = web.Application()
        actor_app.router.add_post("/v1/chat/completions", ok_actor)
        async with TestServer(actor_app) as actor_srv:
            cfg = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="hermes-interactive",
                hermes_api_key="k",
                egress_policy_path="",
                idle_timeout_seconds=60.0,
            )
            ctrl = FakeSubstrateController(cfg, templates=["hermes-interactive"])
            app = sr.create_app(cfg, controller=ctrl, clock=lambda: now[0], start_background_tasks=False)
            router = app[sr.ROUTER_KEY]
            async with TestClient(TestServer(app)) as client:
                r = await client.post(
                    "/v1/chat/completions",
                    headers={"X-OpenWebUI-Chat-Id": "chat-idle-test"},
                    json={"model": "hermes-interactive", "messages": [{"role": "user", "content": "ping"}]},
                )
                assert r.status == 200
                actor_name = sr.derive_actor_name("chat-idle-test", "hermes-interactive")
                assert router.actors[actor_name].state == "RUNNING"

                # Not idle yet at +30s
                now[0] += 30.0
                assert await router.idle_suspender.run_once() == []
                assert ctrl.suspended == []

                # Inflight request at +70s must NOT suspend
                router.actors[actor_name].inflight = 1
                now[0] += 40.0
                assert await router.idle_suspender.run_once() == []

                # Once inflight returns to 0 -> suspends cleanly
                router.actors[actor_name].inflight = 0
                assert await router.idle_suspender.run_once() == [actor_name]
                assert ctrl.suspended == [actor_name]
                assert router.actors[actor_name].state == "SUSPENDED"

                # Already suspended -> no duplicate suspend call
                assert await router.idle_suspender.run_once() == []
                assert len(ctrl.suspended) == 1

    asyncio.run(_run())


def test_woken_actor_non_200_still_tracks_running_for_idle_suspend() -> None:
    async def unauthorized_actor(_req: web.Request) -> web.Response:
        return web.Response(status=401, text="unauthorized")

    async def _run() -> None:
        now = [1000.0]
        actor_app = web.Application()
        actor_app.router.add_post("/v1/chat/completions", unauthorized_actor)
        async with TestServer(actor_app) as actor_srv:
            cfg = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="opencode",
                egress_policy_path="",
                idle_timeout_seconds=60.0,
            )
            ctrl = FakeSubstrateController(cfg, templates=["opencode"])
            app = sr.create_app(cfg, controller=ctrl, clock=lambda: now[0], start_background_tasks=False)
            router = app[sr.ROUTER_KEY]
            async with TestClient(TestServer(app)) as client:
                r = await client.post(
                    "/v1/chat/completions",
                    headers={"X-Session-Id": "chat-401-suspend"},
                    json={"model": "opencode", "messages": [{"role": "user", "content": "ping"}]},
                )
                assert r.status == 502
                actor_name = sr.derive_actor_name("chat-401-suspend", "opencode")
                assert router.actors[actor_name].state == "RUNNING"
                assert router.actors[actor_name].inflight == 0

                now[0] += 61.0
                assert await router.idle_suspender.run_once() == [actor_name]
                assert ctrl.suspended == [actor_name]
                assert router.actors[actor_name].state == "SUSPENDED"

    asyncio.run(_run())


def test_unreachable_upstream_returns_502_and_releases_inflight() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        dead_port = sock.getsockname()[1]

    async def _run() -> None:
        cfg = sr.RouterConfig(
            atenet_addr=f"http://127.0.0.1:{dead_port}",
            actor_template="hermes-interactive",
            hermes_api_key="k",
            egress_policy_path="",
            wake_retry_attempts=1,
        )
        ctrl = FakeSubstrateController(cfg, templates=["hermes-interactive"])
        app = sr.create_app(cfg, controller=ctrl, start_background_tasks=False)
        router = app[sr.ROUTER_KEY]
        chat_id = "chat-unreachable-upstream"
        actor_name = sr.derive_actor_name(chat_id, "hermes-interactive")

        async with TestClient(TestServer(app)) as client:
            for wants_stream in (False, True):
                r = await client.post(
                    "/v1/chat/completions",
                    headers={"X-OpenWebUI-Chat-Id": chat_id},
                    json={
                        "model": "hermes-interactive",
                        "messages": [{"role": "user", "content": "ping"}],
                        "stream": wants_stream,
                    },
                )
                assert r.status == 502
                body = await r.json()
                assert "error" in body
                assert router.actors[actor_name].inflight == 0
                assert router.actors[actor_name].state == "SUSPENDED"

    asyncio.run(_run())


def test_mid_stream_upstream_drop_and_multiline_sse_data() -> None:
    async def dropping_sse_actor(req: web.Request) -> web.StreamResponse:
        resp = web.StreamResponse(status=200, headers={"Content-Type": "text/event-stream; charset=utf-8"})
        await resp.prepare(req)
        await resp.write(
            b"data: line-one\ndata: line-two\n\n"
            b'data: {"id":"cmpl-drop","object":"chat.completion.chunk","created":1700000000,'
            b'"model":"Qwen/Qwen3-32B","choices":[{"index":0,"delta":{"content":"partial"},"finish_reason":null}]}\n\n'
        )
        if req.transport is not None:
            req.transport.close()
        return resp

    async def dropping_json_actor(req: web.Request) -> web.StreamResponse:
        resp = web.StreamResponse(status=200, headers={"Content-Type": "application/json"})
        await resp.prepare(req)
        await resp.write(b'{"choices":[{"message":{"content":"half')
        if req.transport is not None:
            req.transport.close()
        return resp

    async def _run() -> None:
        sse_app = web.Application()
        sse_app.router.add_post("/v1/chat/completions", dropping_sse_actor)
        async with TestServer(sse_app) as actor_srv:
            cfg = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="hermes-interactive",
                hermes_api_key="k",
                egress_policy_path="",
            )
            ctrl = FakeSubstrateController(cfg, templates=["hermes-interactive"])
            app = sr.create_app(cfg, controller=ctrl, start_background_tasks=False)
            router = app[sr.ROUTER_KEY]
            chat_id = "chat-midstream-drop"
            actor_name = sr.derive_actor_name(chat_id, "hermes-interactive")

            async with TestClient(TestServer(app)) as client:
                r = await asyncio.wait_for(
                    client.post(
                        "/v1/chat/completions",
                        headers={"X-OpenWebUI-Chat-Id": chat_id},
                        json={
                            "model": "hermes-interactive",
                            "messages": [{"role": "user", "content": "stream please"}],
                            "stream": True,
                        },
                    ),
                    timeout=5.0,
                )
                assert r.status == 200
                text = await asyncio.wait_for(r.text(), timeout=5.0)
                assert "data: line-one\ndata: line-two\n\n" in text
                assert "partial" in text
                assert router.actors[actor_name].inflight == 0
                assert router.actors[actor_name].state == "RUNNING"

        json_app = web.Application()
        json_app.router.add_post("/v1/chat/completions", dropping_json_actor)
        async with TestServer(json_app) as actor_srv:
            cfg = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="hermes-interactive",
                hermes_api_key="k",
                egress_policy_path="",
            )
            ctrl = FakeSubstrateController(cfg, templates=["hermes-interactive"])
            app = sr.create_app(cfg, controller=ctrl, start_background_tasks=False)
            router = app[sr.ROUTER_KEY]
            chat_id = "chat-midstream-json-drop"
            actor_name = sr.derive_actor_name(chat_id, "hermes-interactive")

            async with TestClient(TestServer(app)) as client:
                r = await asyncio.wait_for(
                    client.post(
                        "/v1/chat/completions",
                        headers={"X-OpenWebUI-Chat-Id": chat_id},
                        json={
                            "model": "hermes-interactive",
                            "messages": [{"role": "user", "content": "stream fallback"}],
                            "stream": True,
                        },
                    ),
                    timeout=5.0,
                )
                assert r.status == 200
                await asyncio.wait_for(r.text(), timeout=5.0)
                assert router.actors[actor_name].inflight == 0

    asyncio.run(_run())


def test_substrate_controller_uses_token_file_and_validates_args(
    tmp_path: pathlib.Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    token_file = tmp_path / "ate-token"
    token_secret = "super-secret-sa-jwt-do-not-pass-on-cmdline"
    token_file.write_text(token_secret + "\n", encoding="utf-8")

    policy_file = tmp_path / "egress-policy.yaml"
    policy_file.write_text("rules: []\n", encoding="utf-8")

    captured_argvs: list[tuple[str, ...]] = []

    class _FakeProc:
        returncode = 0

        async def communicate(self) -> tuple[bytes, bytes]:
            return (b"ok\n", b"")

        def kill(self) -> None:
            pass

        async def wait(self) -> int:
            return 0

    async def fake_exec(*args: str, **_kwargs: Any) -> _FakeProc:
        captured_argvs.append(args)
        return _FakeProc()

    monkeypatch.setattr(asyncio, "create_subprocess_exec", fake_exec)

    cfg = sr.RouterConfig(
        atenet_addr="http://127.0.0.1:8087",
        atespace="agent-hermes-interactive",
        actor_template="hermes-interactive",
    )
    sub_cfg = sc.SubstrateConfig(
        ate_api_endpoint="https://api.ate-system.svc:443",
        ate_token_file=str(token_file),
    )
    ctrl = sc.SubstrateController(cfg, sub_config=sub_cfg)

    async def _run() -> None:
        valid_actor = "agent-0123456789abcdef0123456789abcdef"
        await ctrl.create_actor(valid_actor, actor_template="hermes-interactive")
        await ctrl.apply_egress_policy(valid_actor, str(policy_file))

        assert len(captured_argvs) == 2
        for argv in captured_argvs:
            assert "--token" not in argv
            assert token_secret not in argv
            idx = argv.index("--token-file")
            assert argv[idx + 1] == str(token_file)
            ep_idx = argv.index("--endpoint")
            assert argv[ep_idx + 1] == "https://api.ate-system.svc:443"

        with pytest.raises(sr.RouterValidationError):
            await ctrl.create_actor(valid_actor, actor_template="--bad-template")
        with pytest.raises(sr.RouterValidationError):
            await ctrl.create_actor("agent-01234567", actor_template="hermes-interactive")
        with pytest.raises(sr.RouterValidationError):
            await ctrl.suspend_actor("agent-01234567")
        with pytest.raises(sr.RouterValidationError):
            await ctrl.apply_egress_policy("../escape", str(policy_file))

    asyncio.run(_run())


def test_derive_actor_name_128_bit_and_dns_1123() -> None:
    actor = sr.derive_actor_name("sess-alpha", "hermes-interactive")
    assert actor.startswith("agent-")
    assert len(actor) == 38  # "agent-" (6) + 32 hex chars (128 bits)
    assert len(actor) <= 63
    assert sr._ACTOR_NAME_RE.fullmatch(actor) is not None
    assert sr._K8S_NAME_RE.fullmatch(actor) is not None
    assert actor == sr.derive_actor_name("sess-alpha", "hermes-interactive")

    long_actor = sr.derive_actor_name("s" * 128, "template-" + "x" * 54)
    assert len(long_actor) == 38
    assert len(long_actor) <= 63
    assert sr._ACTOR_NAME_RE.fullmatch(long_actor) is not None
    assert sr._K8S_NAME_RE.fullmatch(long_actor) is not None

    assert sr.derive_actor_name("ab", "c") != sr.derive_actor_name("a", "bc")


def test_router_config_from_env_defaults() -> None:
    live_cfg = sr.RouterConfig.from_env({})
    assert live_cfg.atespace == "agent-hermes-interactive"
    assert live_cfg.actor_template == "hermes"
    assert live_cfg.actor_templates == ()
    assert live_cfg.local_demo_mode is False

    local_cfg = sr.RouterConfig.from_env({"LOCAL_DEMO_MODE": "1"})
    assert local_cfg.atespace == "local-demo"
    assert local_cfg.actor_template == "hermes"
    assert local_cfg.actor_templates == ("hermes", "opencode")
    assert local_cfg.local_demo_mode is True


def test_optional_hermes_api_key_by_template(tmp_path: pathlib.Path) -> None:
    captured: list[dict[str, Any]] = []

    async def mock_actor(req: web.Request) -> web.Response:
        captured.append({"headers": dict(req.headers)})
        return web.json_response(
            {
                "id": "chatcmpl-opencode",
                "object": "chat.completion",
                "created": 1700000000,
                "model": "Qwen/Qwen3-32B",
                "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "ok"}}],
            }
        )

    async def _run() -> None:
        actor_app = web.Application()
        actor_app.router.add_post("/v1/chat/completions", mock_actor)
        async with TestServer(actor_app) as actor_srv:
            cfg = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="hermes",
                hermes_key_file=str(tmp_path / "missing-hermes-key"),
                hermes_api_key="",
                egress_policy_path="",
                local_demo_mode=False,
            )
            ctrl = FakeSubstrateController(cfg, templates=["hermes", "hermes-interactive", "opencode"])
            app = sr.create_app(cfg, controller=ctrl, start_background_tasks=False)
            async with TestClient(TestServer(app)) as client:
                r_ok = await client.post(
                    "/v1/chat/completions",
                    headers={"X-Session-Id": "sess-opencode-1"},
                    json={
                        "model": "opencode",
                        "messages": [{"role": "user", "content": "hi"}],
                        "stream": False,
                    },
                )
                assert r_ok.status == 200
                assert len(captured) == 1
                assert "Authorization" not in captured[0]["headers"]
                assert len(ctrl.created) == 1
                assert ctrl.created[0][1] == "opencode"

                for hermes_tpl in ("hermes", "hermes-interactive"):
                    r_err = await client.post(
                        "/v1/chat/completions",
                        headers={"X-Session-Id": f"sess-{hermes_tpl}-1"},
                        json={
                            "model": hermes_tpl,
                            "messages": [{"role": "user", "content": "hi"}],
                            "stream": False,
                        },
                    )
                    assert r_err.status == 500
                    err_body = await r_err.json()
                    assert "HERMES_API_KEY" in err_body["error"]["message"]

                # Failing Hermes key checks must not create actors or hit upstream.
                assert len(captured) == 1
                assert len(ctrl.created) == 1

            # Mixed-case "Hermes" still requires/resolves HERMES_API_KEY.
            with pytest.raises(RuntimeError, match="HERMES_API_KEY"):
                cfg.resolve_hermes_api_key("Hermes")

            # Non-Hermes templates receive Authorization when a key is configured
            # (needed by opencode-actor / opencode-ax when API_SERVER_KEY is set),
            # while local_demo_mode still restricts its synthetic key to Hermes.
            cfg_with_key = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="hermes",
                hermes_key_file=str(tmp_path / "missing-hermes-key"),
                hermes_api_key="secret-hermes-key",
                egress_policy_path="",
                local_demo_mode=False,
            )
            assert cfg_with_key.resolve_hermes_api_key("Hermes") == "secret-hermes-key"
            assert cfg_with_key.resolve_hermes_api_key("opencode") == "secret-hermes-key"
            app_with_key = sr.create_app(
                cfg_with_key,
                controller=FakeSubstrateController(cfg_with_key, templates=["hermes", "opencode"]),
                start_background_tasks=False,
            )
            async with TestClient(TestServer(app_with_key)) as client_with_key:
                r_key_oc = await client_with_key.post(
                    "/v1/chat/completions",
                    headers={"X-Session-Id": "sess-opencode-with-key"},
                    json={"model": "opencode", "messages": [{"role": "user", "content": "hi"}], "stream": False},
                )
                assert r_key_oc.status == 200
                assert len(captured) == 2
                assert captured[1]["headers"]["Authorization"] == "Bearer secret-hermes-key"

            cfg_local = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="hermes",
                actor_templates=("hermes", "opencode"),
                hermes_key_file=str(tmp_path / "missing-hermes-key"),
                hermes_api_key="",
                egress_policy_path="",
                local_demo_mode=True,
            )
            assert cfg_local.resolve_hermes_api_key("Hermes") == "local-demo-key"
            assert cfg_local.resolve_hermes_api_key("opencode") is None
            app_local = sr.create_app(cfg_local, start_background_tasks=False)
            async with TestClient(TestServer(app_local)) as client_local:
                r_local_oc = await client_local.post(
                    "/v1/chat/completions",
                    headers={"X-Session-Id": "sess-opencode-local"},
                    json={"model": "opencode", "messages": [{"role": "user", "content": "hi"}], "stream": False},
                )
                assert r_local_oc.status == 200
                assert len(captured) == 3
                assert "Authorization" not in captured[2]["headers"]

    asyncio.run(_run())


def test_missing_session_id_isolates_identical_prompts() -> None:
    captured: list[dict[str, Any]] = []

    async def mock_actor(req: web.Request) -> web.Response:
        captured.append({"headers": dict(req.headers)})
        return web.json_response(
            {
                "id": "chatcmpl-iso",
                "object": "chat.completion",
                "created": 1700000000,
                "model": "Qwen/Qwen3-32B",
                "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "ok"}}],
            }
        )

    async def _run() -> None:
        actor_app = web.Application()
        actor_app.router.add_post("/v1/chat/completions", mock_actor)
        async with TestServer(actor_app) as actor_srv:
            cfg = sr.RouterConfig(
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="opencode",
                egress_policy_path="",
                local_demo_mode=False,
            )
            ctrl = FakeSubstrateController(cfg, templates=["opencode"])
            app = sr.create_app(cfg, controller=ctrl, start_background_tasks=False)
            payload = {
                "model": "opencode",
                "messages": [{"role": "user", "content": "identical first prompt"}],
                "stream": False,
            }
            async with TestClient(TestServer(app)) as client:
                r1 = await client.post("/v1/chat/completions", json=payload)
                r2 = await client.post("/v1/chat/completions", json=payload)
                assert r1.status == 200
                assert r2.status == 200

                assert len(captured) == 2
                sid1 = captured[0]["headers"]["X-Session-Id"]
                sid2 = captured[1]["headers"]["X-Session-Id"]
                assert sid1.startswith("sess-")
                assert sid2.startswith("sess-")
                assert sid1 != sid2

                target1 = captured[0]["headers"]["ate-target-actor"]
                target2 = captured[1]["headers"]["ate-target-actor"]
                assert target1 != target2

                assert len(ctrl.created) == 2
                assert ctrl.created[0][0] != ctrl.created[1][0]

    asyncio.run(_run())


def _write_fake_ax(tmp_path: pathlib.Path, log_path: pathlib.Path, *, fail_exists_file: pathlib.Path | None = None) -> pathlib.Path:
    script = tmp_path / "fake-ax"
    exists_guard = f"import os\nif {str(fail_exists_file)!r} and os.path.exists({str(fail_exists_file)!r}) and ('create' in sys.argv or 'apply' in sys.argv):\n    sys.stderr.write('Error: rpc error: code = FailedPrecondition desc = task agent-hermes/x already exists and is immutable\\n')\n    sys.exit(1)\n"
    script.write_text(
        f"#!{sys.executable}\n"
        "import json, sys\n"
        "stdin_data = '' if sys.stdin.isatty() else sys.stdin.read()\n"
        f"with open({str(log_path)!r}, 'a', encoding='utf-8') as f:\n"
        "    f.write(json.dumps({'argv': sys.argv[1:], 'stdin': stdin_data}) + '\\n')\n"
        + (exists_guard if fail_exists_file is not None else ""),
        encoding="utf-8",
    )
    script.chmod(0o755)
    return script


def test_ax_config_from_env_and_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    env = {
        "CONTROLLER": "ax",
        "AX_SERVER_URL": "ax-server.ax-system.svc.cluster.local:8080",
        "AX_GATEWAY_NAME": "llmd-egress",
        "AX_BIN": "/usr/local/bin/ax",
        "AX_APPLY_CMD": "apply",
        "ACTOR_PORT": "8080",
        "ROUTER_CONNECT_URL": "https://atenet-router.ate-system.svc:8444",
        "ACTOR_TEMPLATE": "hermes-ax",
        "ACTOR_TEMPLATES": "hermes-ax,opencode-ax",
    }
    cfg = sr.RouterConfig.from_env(env)
    ax_cfg = axc.AXConfig.from_env(env)
    assert cfg.controller == "ax"
    assert not any(hasattr(cfg, f) for f in ("ax_server_url", "ax_gateway_name", "ax_bin", "ax_apply_cmd", "ax_task_commands", "actor_port", "router_connect_url"))
    assert ax_cfg.ax_server_url == "ax-server.ax-system.svc.cluster.local:8080"
    assert ax_cfg.ax_gateway_name == "llmd-egress"
    assert ax_cfg.ax_bin == "/usr/local/bin/ax"
    assert ax_cfg.ax_apply_cmd == "apply"
    assert ax_cfg.actor_port == 8080
    assert ax_cfg.connect_base_url(cfg.router_base_url) == "https://atenet-router.ate-system.svc:8444"
    # AX release v0.4.0 has no `ax create`, so `apply` is the default.
    assert axc.AXConfig.from_env({}).ax_apply_cmd == "apply"
    assert axc.AXConfig().ax_apply_cmd == "apply"

    derived_cfg = sr.RouterConfig(controller="ax", atenet_addr="atenet-router.ate-system.svc:443")
    derived_ax = axc.AXConfig(actor_port=8080)
    assert derived_ax.connect_base_url(derived_cfg.router_base_url) == "https://atenet-router.ate-system.svc:8444"

    monkeypatch.setenv("AX_SERVER_URL", "ax-server.ax-system.svc.cluster.local:8080")
    router = sr.SessionRouter(cfg)
    assert isinstance(router.controller, axc.AXController)
    assert isinstance(sr.create_controller(sr.RouterConfig(controller="substrate")), sc.SubstrateController)

    with pytest.raises(sr.RouterValidationError):
        sr.RouterConfig(controller="invalid")
    with pytest.raises(sr.RouterValidationError):
        axc.AXConfig(actor_port=0)
    with pytest.raises(sr.RouterValidationError):
        axc.AXConfig(ax_apply_cmd="delete")
    with pytest.raises(sr.RouterValidationError):
        axc.AXConfig(ax_gateway_name="INVALID_UPPER")
    with pytest.raises(sr.RouterValidationError):
        axc.AXConfig(ax_server_url="--help")
    with pytest.raises(sr.RouterValidationError):
        axc.AXConfig(ax_server_url="ax-server:8080\nbad")


def test_ax_controller_lifecycle_create_resume_exists_and_suspend(tmp_path: pathlib.Path) -> None:
    log_path = tmp_path / "ax.jsonl"
    exists_flag = tmp_path / "exists"
    fake_ax = _write_fake_ax(tmp_path, log_path, fail_exists_file=exists_flag)
    actor_name = sr.derive_actor_name("sess-ax-1", "hermes-ax")

    def _read_calls() -> list[dict[str, Any]]:
        if not log_path.exists():
            return []
        return [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line]

    async def _run() -> None:
        cfg = sr.RouterConfig(
            controller="ax",
            atespace="agent-hermes",
            actor_template="hermes-ax",
            actor_templates=("hermes-ax", "opencode-ax"),
        )
        ax_cfg = axc.AXConfig(
            ax_server_url="ax-server:8080",
            ax_gateway_name="llmd-egress",
            ax_bin=str(fake_ax),
            actor_port=8080,
        )
        ctrl = axc.AXController(cfg, ax_config=ax_cfg)

        assert await ctrl.list_actor_templates() == ["hermes-ax", "opencode-ax"]

        # First creation: apply -f - (the AX v0.4.0 default) followed by resume task
        await ctrl.create_actor(actor_name, actor_template="hermes-ax")
        calls = _read_calls()
        assert len(calls) == 2
        assert calls[0]["argv"] == ["--server", "ax-server:8080", "apply", "-a", "agent-hermes", "-f", "-"]
        manifest = calls[0]["stdin"]
        assert "apiVersion: ax.io/v1alpha1" in manifest
        assert "kind: Task" in manifest
        assert f'name: "{actor_name}"' in manifest
        assert 'name: "hermes-ax"' in manifest
        assert 'name: "llmd-egress"' in manifest
        assert 'value: "/workspace"' in manifest
        assert 'value: "/workspace/.hermes"' in manifest
        assert 'value: "8080"' in manifest
        assert "hermes gateway run" in manifest
        assert "/tmp/agent-warmup-done" in manifest
        assert "base64" not in manifest
        assert "terminal" in manifest and "file" in manifest
        for line in manifest.splitlines():
            assert "\\n" not in line
        assert calls[1]["argv"] == ["--server", "ax-server:8080", "resume", "task", actor_name, "-a", "agent-hermes"]

        # Egress policy is a no-op (bound via Gateway)
        await ctrl.apply_egress_policy(actor_name, "/nonexistent/egress.yaml")
        assert len(_read_calls()) == 2

        # Already exists: ignored, still resumes so a crash between create and resume never strands the actor
        exists_flag.write_text("1", encoding="utf-8")
        await ctrl.create_actor(actor_name, actor_template="hermes-ax")
        calls = _read_calls()
        assert len(calls) == 4
        assert calls[2]["argv"] == ["--server", "ax-server:8080", "apply", "-a", "agent-hermes", "-f", "-"]
        assert calls[3]["argv"] == ["--server", "ax-server:8080", "resume", "task", actor_name, "-a", "agent-hermes"]

        # Suspend
        await ctrl.suspend_actor(actor_name)
        calls = _read_calls()
        assert len(calls) == 5
        assert calls[4]["argv"] == ["--server", "ax-server:8080", "suspend", "task", actor_name, "-a", "agent-hermes"]

        # AX_APPLY_CMD=create (AX builds after google/ax#874) with OpenCode harness
        exists_flag.unlink()
        cfg_apply = sr.RouterConfig(
            controller="ax",
            atespace="agent-hermes",
            actor_template="opencode-ax",
        )
        ax_apply = axc.AXConfig(
            ax_bin=str(fake_ax),
            ax_apply_cmd="create",
            actor_port=8080,
            ax_gateway_name="",
        )
        ctrl_apply = axc.AXController(cfg_apply, ax_config=ax_apply)
        actor2 = sr.derive_actor_name("sess-ax-2", "opencode-ax")
        await ctrl_apply.create_actor(actor2, actor_template="opencode-ax")
        calls = _read_calls()
        assert calls[5]["argv"] == ["create", "-a", "agent-hermes", "-f", "-"]
        assert "gateway:" not in calls[5]["stdin"]
        assert "commands:" in calls[5]["stdin"]
        assert "opencode serve" in calls[5]["stdin"]
        assert "OPENCODE_CONFIG" in calls[5]["stdin"]
        assert calls[6]["argv"] == ["resume", "task", actor2, "-a", "agent-hermes"]

        # Custom non-Hermes/non-OpenCode harness leaves commands unset unless AX_TASK_COMMANDS is set
        cfg_custom = sr.RouterConfig(controller="ax", atespace="agent-hermes", actor_template="custom-ax")
        ctrl_custom = axc.AXController(cfg_custom, ax_config=ax_apply)
        actor3 = sr.derive_actor_name("sess-ax-3", "custom-ax")
        await ctrl_custom.create_actor(actor3, actor_template="custom-ax")
        calls = _read_calls()
        assert "commands:" not in calls[7]["stdin"]

    asyncio.run(_run())


class FakeAXController(axc.AXController):
    """In-memory AXController recording lifecycle calls while preserving AX transport/retry semantics."""

    def __init__(self, config: sr.RouterConfig, *, ax_config: axc.AXConfig | None = None, templates: list[str] | None = None) -> None:
        super().__init__(config, ax_config=ax_config)
        self.templates = list(templates if templates is not None else ["hermes-ax"])
        self.created: list[tuple[str, str]] = []
        self.suspended: list[str] = []

    async def list_actor_templates(self) -> list[str]:
        return list(self.templates)

    async def create_actor(self, actor_name: str, *, actor_template: str) -> None:
        self.created.append((actor_name, actor_template))

    async def suspend_actor(self, actor_name: str) -> None:
        self.suspended.append(actor_name)


def _ax_turn_one(statuses: list[int], *, controller: str) -> tuple[int, list[int], "sr.SessionRouter", str]:
    """Runs one turn against an actor that answers `statuses` in order, then 200."""
    attempts: list[int] = []

    async def actor(_req: web.Request) -> web.Response:
        status = statuses[len(attempts)] if len(attempts) < len(statuses) else 200
        attempts.append(status)
        if status != 200:
            return web.Response(status=status, text="starting")
        return web.json_response({"id": "c1", "object": "chat.completion", "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}}]})

    async def _run() -> tuple[int, sr.SessionRouter]:
        actor_app = web.Application()
        actor_app.router.add_post("/v1/chat/completions", actor)
        async with TestServer(actor_app) as actor_srv:
            cfg = sr.RouterConfig(
                controller=controller,
                atenet_addr=str(actor_srv.make_url("")).rstrip("/"),
                actor_template="hermes-ax",
                hermes_api_key="k",
                egress_policy_path="",
                wake_retry_attempts=16,
                wake_retry_delay_seconds=0.0,
            )
            ctrl: sr.ActorController = (
                FakeAXController(cfg, ax_config=axc.AXConfig(actor_port=80), templates=["hermes-ax"])
                if controller == "ax"
                else FakeSubstrateController(cfg, templates=["hermes-ax"])
            )
            app = sr.create_app(cfg, controller=ctrl, start_background_tasks=False)
            async with TestClient(TestServer(app)) as client:
                r = await client.post(
                    "/v1/chat/completions",
                    headers={"X-Session-Id": "sess-ax-turn1"},
                    json={"model": "hermes-ax", "messages": [{"role": "user", "content": "hi"}]},
                )
                await r.read()
                return r.status, app[sr.ROUTER_KEY]

    status, router = asyncio.run(_run())
    return status, attempts, router, sr.derive_actor_name("sess-ax-turn1", "hermes-ax")


def test_ax_turn_one_retries_502_503_504_while_hermes_starts() -> None:
    status, attempts, _, _ = _ax_turn_one([503, 502, 504, 502], controller="ax")
    assert status == 200
    assert attempts == [503, 502, 504, 502, 200]

    # CONTROLLER=substrate keeps its behavior: 502 is not retried.
    status, attempts, _, _ = _ax_turn_one([502], controller="substrate")
    assert status == 502
    assert attempts == [502]


def test_ax_actor_is_running_after_resume_even_if_turn_fails() -> None:
    status, _, router, actor_name = _ax_turn_one([500], controller="ax")
    assert status == 502
    entry = router.actors[actor_name]
    assert entry.state == "RUNNING"

    async def _sweep() -> list[str]:
        return await router.idle_suspender.run_once(now=entry.last_active_at + router.config.idle_timeout_seconds)

    assert asyncio.run(_sweep()) == [actor_name]


def test_ax_manifest_uses_apply_and_30s_wake_retry_budget() -> None:
    deploy_sh = _ROUTER_DIR.parent / "deploy" / "deploy.sh"
    res = subprocess.run(
        [str(deploy_sh), "--frontend", "adk-web", "--controller", "ax", "--dry-run"],
        capture_output=True,
        text=True,
        check=True,
    )
    env = dict(re.findall(r'- name: ([A-Z_]+)\n\s+value: "([^"]*)"', res.stdout))
    assert env["CONTROLLER"] == "ax"
    assert env["AX_APPLY_CMD"] == "apply"
    assert env["ACTOR_PORT"] == "8080"
    assert int(env["WAKE_RETRY_ATTEMPTS"]) * float(env["WAKE_RETRY_DELAY_SECONDS"]) >= 30


def test_http_connect_forwarding_non_streaming_streaming_and_retry() -> None:
    recorded_connects: list[dict[str, Any]] = []
    fail_first_connect = [True]

    async def handle_proxy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            req_line = (await reader.readline()).decode("latin-1").strip()
            headers: dict[str, str] = {}
            while True:
                line = (await reader.readline()).decode("latin-1").strip()
                if not line:
                    break
                k, v = line.split(":", 1)
                headers[k.lower()] = v.strip()

            entry: dict[str, Any] = {"connect_line": req_line, "connect_headers": headers}
            recorded_connects.append(entry)

            if fail_first_connect[0]:
                fail_first_connect[0] = False
                writer.write(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 6\r\n\r\nwaking")
                await writer.drain()
                return

            writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await writer.drain()

            inner_line = (await reader.readline()).decode("latin-1").strip()
            inner_headers: dict[str, str] = {}
            while True:
                line = (await reader.readline()).decode("latin-1").strip()
                if not line:
                    break
                k, v = line.split(":", 1)
                inner_headers[k.lower()] = v.strip()
            cl = int(inner_headers.get("content-length", "0"))
            raw_body = await reader.readexactly(cl) if cl > 0 else b""
            body = json.loads(raw_body.decode("utf-8"))
            entry["inner_line"] = inner_line
            entry["inner_headers"] = inner_headers
            entry["inner_body"] = body

            if not body.get("stream"):
                resp_bytes = json.dumps(
                    {
                        "id": "chatcmpl-connect-1",
                        "object": "chat.completion",
                        "choices": [{"index": 0, "message": {"role": "assistant", "content": "hello over connect"}}],
                    }
                ).encode("utf-8")
                writer.write(
                    f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {len(resp_bytes)}\r\nX-Agent-Turn-Trace: ok\r\n\r\n".encode("latin-1")
                    + resp_bytes
                )
                await writer.drain()
            else:
                writer.write(
                    b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\n\r\n"
                )
                chunks = [
                    b'event: agent.tool.progress\ndata: {"tool":"terminal","label":"ls","status":"running"}\n\n',
                    b'data: {"id":"cmpl-2","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"streamed"},"finish_reason":null}]}\n\n',
                    b"data: [DONE]\n\n",
                ]
                for c in chunks:
                    writer.write(f"{len(c):x}\r\n".encode("latin-1") + c + b"\r\n")
                    await writer.drain()
                writer.write(b"0\r\n\r\n")
                await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _run() -> None:
        proxy_srv = await asyncio.start_server(handle_proxy, "127.0.0.1", 0)
        proxy_port = proxy_srv.sockets[0].getsockname()[1]
        async with proxy_srv:
            cfg = sr.RouterConfig(
                controller="ax",
                atespace="agent-hermes",
                actor_template="hermes-ax",
                actor_templates=("hermes-ax",),
                hermes_api_key="connect-secret",
                wake_retry_attempts=3,
                wake_retry_delay_seconds=0.01,
            )
            ax_cfg = axc.AXConfig(
                actor_port=8080,
                router_connect_url=f"http://127.0.0.1:{proxy_port}",
            )
            ctrl = FakeAXController(cfg, ax_config=ax_cfg, templates=["hermes-ax"])
            app = sr.create_app(cfg, controller=ctrl, start_background_tasks=False)
            session_id = "sess-connect-1"
            expected_actor = sr.derive_actor_name(session_id, "hermes-ax")

            async with TestClient(TestServer(app)) as client:
                root = await (await client.get("/")).json()
                assert root["controller"] == "ax"

                # Non-streaming (retries past initial 503 on CONNECT)
                r1 = await client.post(
                    "/v1/chat/completions",
                    headers={"X-Session-Id": session_id},
                    json={"model": "hermes-ax", "messages": [{"role": "user", "content": "hi"}], "stream": False},
                )
                assert r1.status == 200
                data1 = await r1.json()
                assert data1["choices"][0]["message"]["content"] == "hello over connect"

                # Verify exact CONNECT wire format
                assert len(recorded_connects) == 2
                assert recorded_connects[0]["connect_line"] == f"CONNECT {expected_actor}:8080 HTTP/1.1"
                assert recorded_connects[1]["connect_line"] == f"CONNECT {expected_actor}:8080 HTTP/1.1"
                assert recorded_connects[1]["connect_headers"]["host"] == f"{expected_actor}:8080"
                assert recorded_connects[1]["connect_headers"]["ate-target-actor"] == f"agent-hermes/{expected_actor}"
                assert recorded_connects[1]["inner_line"] == "POST /v1/chat/completions HTTP/1.1"
                assert recorded_connects[1]["inner_headers"]["authorization"] == "Bearer connect-secret"

                # Streaming SSE (chunked transfer encoding)
                r2 = await client.post(
                    "/v1/chat/completions",
                    headers={"X-Session-Id": session_id},
                    json={"model": "hermes-ax", "messages": [{"role": "user", "content": "stream"}], "stream": True},
                )
                assert r2.status == 200
                assert "text/event-stream" in r2.headers["Content-Type"]
                sse_text = await r2.text()
                assert "Running tool `terminal`: `ls`..." in sse_text
                assert "streamed" in sse_text
                assert "data: [DONE]" in sse_text

    asyncio.run(_run())


def test_http_connect_rejects_header_crlf_injection() -> None:
    async def handle_proxy(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                line = await reader.readline()
                if not line or line in (b"\r\n", b"\n"):
                    break
            writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _run() -> None:
        proxy_srv = await asyncio.start_server(handle_proxy, "127.0.0.1", 0)
        proxy_port = proxy_srv.sockets[0].getsockname()[1]
        async with proxy_srv:
            ctx = axc._ConnectPostContext(
                f"http://127.0.0.1:{proxy_port}",
                actor_name="agent-" + "0" * 32,
                actor_port=8080,
                atespace="agent-hermes",
                path="/v1/chat/completions",
                json_body={"messages": [{"role": "user", "content": "hi"}]},
                headers={"Authorization": "Bearer ok\r\nX-Evil: injected"},
                ssl_param=False,
                timeout=5.0,
            )
            with pytest.raises(sr.RouterValidationError):
                async with ctx:
                    pass

    asyncio.run(_run())


def test_default_hermes_commands_and_toolsets_config(tmp_path: pathlib.Path) -> None:
    default_cfg = axc.AXConfig.from_env({})
    assert default_cfg.hermes_toolsets == ("terminal", "file")

    custom_cfg = axc.AXConfig.from_env({"HERMES_TOOLSETS": " terminal , file , terminal , web "})
    assert custom_cfg.hermes_toolsets == ("terminal", "file", "web")

    empty_cfg = axc.AXConfig.from_env({"HERMES_TOOLSETS": ""})
    assert empty_cfg.hermes_toolsets == ()

    for bad in ("bad tool", "UPPER", "terminal;rm", "a'b"):
        with pytest.raises(sr.RouterValidationError):
            axc.AXConfig.from_env({"HERMES_TOOLSETS": bad})
        with pytest.raises(sr.RouterValidationError):
            axc._default_hermes_commands([bad])

    cmds = axc._default_hermes_commands()
    assert cmds[:2] == ["/bin/sh", "-c"]
    assert all("\n" not in arg and "\r" not in arg for arg in cmds)
    script = cmds[2]
    assert "base64" not in script
    assert "HOME=/workspace" in script
    assert "HERMES_HOME=/workspace/.hermes" in script
    assert "/tmp/agent-warmup-done" in script
    assert "exec hermes gateway run" in script

    # Execute rendered startup script against a temp copy of config.yaml.tmpl.
    opt_dir = tmp_path / "opt-hermes"
    opt_dir.mkdir()
    tmpl = (
        "model:\n"
        "  default: ${MODEL_NAME}\n"
        "  provider: custom\n"
        "  max_tokens: ${MAX_TOKENS}\n"
        "  context_length: ${CONTEXT_LENGTH}\n"
        "providers:\n"
        "  custom:\n"
        "    base_url: ${MODEL_BASE_URL}\n"
        "platform_toolsets:\n"
        "  api_server: []\n"
        "gateway:\n"
        "  api_server:\n"
        "    enabled: true\n"
        "    host: 0.0.0.0\n"
        "    port: 80\n"
    )
    (opt_dir / "config.yaml.tmpl").write_text(tmpl, encoding="utf-8")
    (opt_dir / "hermes-persona.md").write_text("# persona\n", encoding="utf-8")

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    capture_file = tmp_path / "hermes-invoked.json"
    fake_hermes = bin_dir / "hermes"
    fake_hermes.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        f"open({str(capture_file)!r}, 'w', encoding='utf-8').write(json.dumps("
        "{'argv': sys.argv[1:], 'HOME': os.environ.get('HOME'), 'HERMES_HOME': os.environ.get('HERMES_HOME')}))\n",
        encoding="utf-8",
    )
    fake_hermes.chmod(0o755)

    ws_dir = tmp_path / "workspace"
    warmup_file = tmp_path / "agent-warmup-done"
    relocated_script = (
        script.replace("/opt/hermes", str(opt_dir)).replace("/workspace", str(ws_dir))
    )
    env = {
        "PATH": f"{bin_dir}:{os.environ.get('PATH', '')}",
        "HOME": "/data",
        "HERMES_HOME": "/data/.hermes",
        "MODEL_NAME": "Qwen/Qwen3-32B",
        "MAX_TOKENS": "2048",
        "CONTEXT_LENGTH": "65536",
        "MODEL_BASE_URL": "http://llmd.local/v1",
        "WARMUP_DONE_FILE": str(warmup_file),
    }
    res = subprocess.run(["/bin/sh", "-c", relocated_script], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr

    rendered_cfg = (ws_dir / ".hermes" / "config.yaml").read_text(encoding="utf-8")
    assert '  api_server: ["terminal", "file"]\n' in rendered_cfg
    assert "    port: 8080\n" in rendered_cfg
    assert "  default: Qwen/Qwen3-32B\n" in rendered_cfg
    assert "  max_tokens: 2048\n" in rendered_cfg
    assert "    base_url: http://llmd.local/v1\n" in rendered_cfg
    assert (ws_dir / "AGENTS.md").read_text(encoding="utf-8") == "# persona\n"
    assert warmup_file.is_file()
    invoked = json.loads(capture_file.read_text(encoding="utf-8"))
    assert invoked == {"argv": ["gateway", "run"], "HOME": str(ws_dir), "HERMES_HOME": str(ws_dir / ".hermes")}

    # Verify empty and custom toolset overrides also render cleanly.
    for toolsets, expected_line in (([], "  api_server: []\n"), (["terminal", "web"], '  api_server: ["terminal", "web"]\n')):
        ts_script = (
            axc._default_hermes_commands(toolsets)[2]
            .replace("/opt/hermes", str(opt_dir))
            .replace("/workspace", str(ws_dir))
        )
        res_ts = subprocess.run(["/bin/sh", "-c", ts_script], env=env, capture_output=True, text=True, check=False)
        assert res_ts.returncode == 0, res_ts.stderr
        assert expected_line in (ws_dir / ".hermes" / "config.yaml").read_text(encoding="utf-8")


def test_ax_controller_timeout_and_connect_aexit_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = sr.RouterConfig(controller="ax")
    monkeypatch.delenv("AX_COMMAND_TIMEOUT_SECONDS", raising=False)
    assert axc.AXController(cfg)._timeout == 120.0
    assert axc.AXController(cfg, command_timeout=45.0)._timeout == 45.0

    monkeypatch.setenv("AX_COMMAND_TIMEOUT_SECONDS", "240")
    assert axc.AXController(cfg)._timeout == 240.0

    for bad in ("0", "-5", "abc", "inf"):
        monkeypatch.setenv("AX_COMMAND_TIMEOUT_SECONDS", bad)
        with pytest.raises(sr.RouterValidationError):
            axc.AXController(cfg)
    monkeypatch.delenv("AX_COMMAND_TIMEOUT_SECONDS", raising=False)

    seen_timeouts: list[float | None] = []
    closed = [False]

    class _HangingWriter:
        def close(self) -> None:
            closed[0] = True

        async def wait_closed(self) -> None:
            await asyncio.sleep(60)

    async def _fake_wait_for(aw: Any, timeout: float | None = None) -> Any:
        seen_timeouts.append(timeout)
        aw.close()
        raise asyncio.TimeoutError()

    monkeypatch.setattr(asyncio, "wait_for", _fake_wait_for)
    ctx = axc._ConnectPostContext(
        "http://127.0.0.1:8444",
        actor_name="agent-" + "0" * 32,
        actor_port=8080,
        atespace="agent-hermes",
        path="/v1/chat/completions",
        json_body={},
        headers={},
        ssl_param=False,
        timeout=10.0,
    )
    ctx._writer = _HangingWriter()  # type: ignore[assignment]
    asyncio.run(ctx.__aexit__(None, None, None))
    assert closed[0] is True
    assert ctx._writer is None
    assert seen_timeouts == [5.0]


def test_connect_body_reader_strict_chunked_and_content_length() -> None:
    async def _read_all(headers: list[tuple[str, str]], payload: bytes) -> bytes:
        reader = asyncio.StreamReader()
        reader.feed_data(payload)
        reader.feed_eof()
        body = axc._ConnectBodyReader(reader, axc._CaseInsensitiveHeaders(headers), axc.time.monotonic() + 5.0)
        return b"".join([chunk async for chunk in body.iter_any()])

    async def _run() -> None:
        # Final coding is chunked -> decoded as chunked.
        assert await _read_all([("Transfer-Encoding", "gzip, CHUNKED")], b"5\r\nhello\r\n0\r\n\r\n") == b"hello"
        # Non-final or substring "chunked" -> not treated as chunked.
        assert await _read_all([("Transfer-Encoding", "chunked, gzip")], b"raw-body") == b"raw-body"
        assert await _read_all([("Transfer-Encoding", "notchunked")], b"raw-body") == b"raw-body"

        # Invalid Content-Length values.
        for bad_cl in ("-1", "-100", "abc"):
            with pytest.raises(ConnectionError):
                await _read_all([("Content-Length", bad_cl)], b"")

        # Malformed or truncated chunked payloads.
        for bad_chunked in (
            b"zz\r\nhello\r\n0\r\n\r\n",
            b"-1\r\n",
            b"5\r\nhelloXX0\r\n\r\n",
            b"5\r\nhel",
            b"5\r\nhello\r",
        ):
            with pytest.raises(ConnectionError):
                await _read_all([("Transfer-Encoding", "chunked")], bad_chunked)

    asyncio.run(_run())


def test_core_server_has_no_ax_controller_branches() -> None:
    server_src = (_ROUTER_DIR / "server.py").read_text(encoding="utf-8")
    assert 'controller == "ax"' not in server_src
    assert "ax_server_url" not in server_src
    assert "actor_port" not in server_src


def test_default_opencode_commands_for_ax(tmp_path: pathlib.Path) -> None:
    cmds = axc._default_opencode_commands()
    assert cmds[:2] == ["/bin/sh", "-c"]
    assert all("\n" not in arg and "\r" not in arg for arg in cmds)
    script = cmds[2]
    assert "OPENCODE_CONFIG=/workspace/.config/opencode/opencode.json" in script
    assert "OPENCODE_SESSIONS_FILE=/workspace/.opencode-sessions.json" in script

    # Exercise both the llm-d adapter path and the stock `opencode serve` fallback.
    opt_dir = tmp_path / "opt-opencode"
    opt_dir.mkdir()
    (opt_dir / "opencode.json.tmpl").write_text(
        json.dumps(
            {
                "model": "llmd/${MODEL_NAME}",
                "provider": {
                    "llmd": {
                        "models": {
                            "${MODEL_NAME}": {
                                "name": "${MODEL_NAME}",
                                "limit": {"context": 65536, "output": 4096},
                            }
                        }
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    adapter_capture = tmp_path / "adapter-invoked.json"
    (opt_dir / "adapter.py").write_text(
        "import json, os, sys\n"
        f"open({str(adapter_capture)!r}, 'w', encoding='utf-8').write(json.dumps("
        "{'argv': sys.argv[1:], 'OPENCODE_CONFIG': os.environ.get('OPENCODE_CONFIG'), "
        "'OPENCODE_SESSIONS_FILE': os.environ.get('OPENCODE_SESSIONS_FILE'), "
        "'API_SERVER_PORT': os.environ.get('API_SERVER_PORT')}))\n",
        encoding="utf-8",
    )

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    opencode_capture = tmp_path / "opencode-serve.json"
    fake_opencode = bin_dir / "opencode"
    fake_opencode.write_text(
        f"#!{sys.executable}\n"
        "import json, os, sys\n"
        f"open({str(opencode_capture)!r}, 'w', encoding='utf-8').write(json.dumps("
        "{'argv': sys.argv[1:], 'HOME': os.environ.get('HOME')}))\n",
        encoding="utf-8",
    )
    fake_opencode.chmod(0o755)

    ws_dir = tmp_path / "workspace"
    relocated_adapter_script = script.replace("/opt/opencode", str(opt_dir)).replace("/workspace", str(ws_dir))
    env = {
        "PATH": f"{bin_dir}:{os.environ.get('PATH', '')}",
        "MODEL_NAME": "Qwen/Qwen3-32B",
        "CONTEXT_LENGTH": "65536",
        "MAX_TOKENS": "2048",
        "API_SERVER_PORT": "8080",
    }
    res = subprocess.run(["/bin/sh", "-c", relocated_adapter_script], env=env, capture_output=True, text=True, check=False)
    assert res.returncode == 0, res.stderr

    rendered_cfg = json.loads((ws_dir / ".config" / "opencode" / "opencode.json").read_text(encoding="utf-8"))
    assert rendered_cfg["model"] == "llmd/Qwen/Qwen3-32B"
    adapter_data = json.loads(adapter_capture.read_text(encoding="utf-8"))
    assert adapter_data["argv"][:1] == ["--opencode-pid"]
    assert adapter_data["OPENCODE_CONFIG"] == str(ws_dir / ".config" / "opencode" / "opencode.json")
    assert adapter_data["OPENCODE_SESSIONS_FILE"] == str(ws_dir / ".opencode-sessions.json")
    assert adapter_data["API_SERVER_PORT"] == "8080"

    # Fallback when /opt/opencode/adapter.py does not exist (plain opencode image)
    fallback_script = script.replace("/opt/opencode", str(tmp_path / "missing-opt")).replace("/workspace", str(ws_dir))
    res_fb = subprocess.run(["/bin/sh", "-c", fallback_script], env=env, capture_output=True, text=True, check=False)
    assert res_fb.returncode == 0, res_fb.stderr
    serve_data = json.loads(opencode_capture.read_text(encoding="utf-8"))
    assert serve_data == {"argv": ["serve", "--hostname", "0.0.0.0", "--port", "8080"], "HOME": str(ws_dir)}


def test_ax_controller_ai_gateway_env_injection_and_validation(tmp_path: pathlib.Path) -> None:
    with pytest.raises(sr.RouterValidationError):
        axc.AXConfig(ai_gateway="invalid")
    with pytest.raises(sr.RouterValidationError):
        axc.AXConfig(model_base_url="http://kong:80/v1 bad")
    with pytest.raises(sr.RouterValidationError):
        axc.AXConfig(ai_gateway_api_key="bad\nkey")

    key_file = tmp_path / "AI_GATEWAY_API_KEY"
    key_file.write_text("demo-gw-key-from-file\n", encoding="utf-8")

    log_path = tmp_path / "ax-gw.jsonl"
    fake_ax = _write_fake_ax(tmp_path, log_path)
    actor_name = sr.derive_actor_name("sess-ax-gw", "hermes-ax")

    async def _run() -> None:
        cfg = sr.RouterConfig(controller="ax", atespace="agent-hermes", actor_template="hermes-ax")
        for gw, url in (
            ("kong", "http://kong-gateway-proxy.ai-gateway.svc.cluster.local:80/v1"),
            ("litellm", "http://litellm.ai-gateway.svc.cluster.local:4000/v1"),
        ):
            ax_cfg = axc.AXConfig.from_env(
                {
                    "AX_BIN": str(fake_ax),
                    "AX_GATEWAY_NAME": "ai-gateway-egress",
                    "ACTOR_PORT": "8080",
                    "AI_GATEWAY": gw,
                    "MODEL_BASE_URL": url,
                    "AI_GATEWAY_KEY_FILE": str(key_file),
                }
            )
            ctrl = axc.AXController(cfg, ax_config=ax_cfg)
            await ctrl.create_actor(actor_name, actor_template="hermes-ax")

    asyncio.run(_run())
    calls = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines() if line]
    assert len(calls) == 4
    for idx, expected_url in (
        (0, "http://kong-gateway-proxy.ai-gateway.svc.cluster.local:80/v1"),
        (2, "http://litellm.ai-gateway.svc.cluster.local:4000/v1"),
    ):
        manifest = calls[idx]["stdin"]
        assert 'name: "ai-gateway-egress"' in manifest
        assert f'value: "{expected_url}"' in manifest
        assert 'name: "OPENAI_API_KEY"' in manifest
        assert 'name: "AI_GATEWAY_API_KEY"' in manifest
        assert 'value: "demo-gw-key-from-file"' in manifest
