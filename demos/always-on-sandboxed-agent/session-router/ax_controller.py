# SPDX-License-Identifier: Apache-2.0
"""AX (`ax.io/v1alpha1`) Task/Gateway sandbox controller and HTTP CONNECT transport."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
import json
import math
import os
import pathlib
import re
import ssl
import time
from typing import Any, AsyncIterator
from urllib.parse import urlsplit

import aiohttp

from server import (
    _ACTOR_NAME_RE,
    _K8S_NAME_RE,
    ActorController,
    RouterConfig,
    RouterValidationError,
    SubstrateCommandError,
    _num,
)

_TOOLSET_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_DEFAULT_HERMES_TOOLSETS: tuple[str, ...] = ("terminal", "file")
_VALID_AI_GATEWAYS: tuple[str, ...] = ("none", "kong", "litellm")


@dataclass(frozen=True)
class AXConfig:
    """AX-specific configuration parsed separately from core RouterConfig."""

    ax_server_url: str = ""
    ax_gateway_name: str = "llmd-egress"
    ax_bin: str = "ax"
    # AX release v0.4.0 has only `apply`; `create` is for newer AX builds (after google/ax#874).
    ax_apply_cmd: str = "apply"
    ax_task_commands: tuple[str, ...] = ()
    hermes_toolsets: tuple[str, ...] = _DEFAULT_HERMES_TOOLSETS
    actor_port: int = 80
    router_connect_url: str = ""
    command_timeout: float = 120.0
    ai_gateway: str = "none"
    model_base_url: str = ""
    ai_gateway_api_key: str = ""
    ai_gateway_key_file: str = "/var/run/secrets/ai-gateway/AI_GATEWAY_API_KEY"

    def __post_init__(self) -> None:
        if not (1 <= self.actor_port <= 65535):
            raise RouterValidationError(f"ACTOR_PORT out of range: {self.actor_port}")
        if self.ax_server_url and (any(c.isspace() for c in self.ax_server_url) or self.ax_server_url.startswith("-")):
            raise RouterValidationError(f"Invalid AX_SERVER_URL: {self.ax_server_url!r}")
        if self.ax_gateway_name and not _K8S_NAME_RE.fullmatch(self.ax_gateway_name):
            raise RouterValidationError(f"Invalid AX_GATEWAY_NAME: {self.ax_gateway_name!r}")
        if self.ax_apply_cmd not in ("create", "apply"):
            raise RouterValidationError(f"AX_APPLY_CMD must be 'create' or 'apply', got {self.ax_apply_cmd!r}")
        if not self.ax_bin.strip():
            raise RouterValidationError("AX_BIN must not be empty")
        if not math.isfinite(self.command_timeout) or self.command_timeout <= 0:
            raise RouterValidationError(f"AX_COMMAND_TIMEOUT_SECONDS must be finite and > 0, got {self.command_timeout!r}")
        if self.ai_gateway not in _VALID_AI_GATEWAYS:
            raise RouterValidationError(f"AI_GATEWAY must be one of {_VALID_AI_GATEWAYS}, got {self.ai_gateway!r}")
        if self.model_base_url and any(c.isspace() for c in self.model_base_url):
            raise RouterValidationError(f"Invalid MODEL_BASE_URL: {self.model_base_url!r}")
        if any(c in ("\r", "\n") for c in self.ai_gateway_api_key):
            raise RouterValidationError("Invalid control character in AI_GATEWAY_API_KEY")
        if self.hermes_toolsets:
            deduped_ts = list(dict.fromkeys(str(t).strip() for t in self.hermes_toolsets))
            if any(not t or not _TOOLSET_NAME_RE.fullmatch(t) for t in deduped_ts):
                raise RouterValidationError(f"Invalid HERMES_TOOLSETS: {self.hermes_toolsets!r}")
            object.__setattr__(self, "hermes_toolsets", tuple(deduped_ts))

    def resolve_ai_gateway_api_key(self) -> str:
        if self.ai_gateway_api_key.strip():
            return self.ai_gateway_api_key.strip()
        if self.ai_gateway_key_file:
            p = pathlib.Path(self.ai_gateway_key_file)
            if p.is_file():
                val = p.read_text(encoding="utf-8").strip()
                if val:
                    return val
        return ""

    def connect_base_url(self, router_base_url: str) -> str:
        raw = self.router_connect_url.strip().rstrip("/")
        if raw:
            return raw if raw.startswith(("http://", "https://")) else f"https://{raw}"
        parsed = urlsplit(router_base_url)
        host = parsed.hostname or "atenet-router.ate-system.svc"
        if ":" in host:
            host = f"[{host}]"
        return f"{parsed.scheme}://{host}:8444"

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "AXConfig":
        src = os.environ if env is None else env

        def _env_or_default(key: str, default: str) -> str:
            return src.get(key, default).strip() or default

        raw_ax_cmds = src.get("AX_TASK_COMMANDS", "").strip()
        ax_task_commands: tuple[str, ...] = ()
        if raw_ax_cmds:
            try:
                parsed_cmds = json.loads(raw_ax_cmds)
            except ValueError as exc:
                raise RouterValidationError(f"AX_TASK_COMMANDS must be a JSON string array: {exc}") from exc
            if not isinstance(parsed_cmds, list) or not all(isinstance(c, str) for c in parsed_cmds):
                raise RouterValidationError("AX_TASK_COMMANDS must be a JSON string array")
            ax_task_commands = tuple(parsed_cmds)
        hermes_toolsets = (
            tuple(t.strip() for t in src["HERMES_TOOLSETS"].split(",") if t.strip())
            if "HERMES_TOOLSETS" in src
            else _DEFAULT_HERMES_TOOLSETS
        )
        return cls(
            ax_server_url=src.get("AX_SERVER_URL", "").strip(),
            ax_gateway_name=src["AX_GATEWAY_NAME"].strip() if "AX_GATEWAY_NAME" in src else "llmd-egress",
            ax_bin=_env_or_default("AX_BIN", "ax"),
            ax_apply_cmd=_env_or_default("AX_APPLY_CMD", "apply").lower(),
            ax_task_commands=ax_task_commands,
            hermes_toolsets=hermes_toolsets,
            actor_port=_num(src, "ACTOR_PORT", 80, int),
            router_connect_url=src.get("ROUTER_CONNECT_URL", "").strip(),
            command_timeout=_num(src, "AX_COMMAND_TIMEOUT_SECONDS", 120.0, float),
            ai_gateway=_env_or_default("AI_GATEWAY", "none").lower(),
            model_base_url=src.get("MODEL_BASE_URL", "").strip(),
            ai_gateway_api_key=src.get("AI_GATEWAY_API_KEY", "").strip(),
            ai_gateway_key_file=_env_or_default("AI_GATEWAY_KEY_FILE", "/var/run/secrets/ai-gateway/AI_GATEWAY_API_KEY"),
        )


def _is_hermes_template(name: str) -> bool:
    tpl = name.strip().lower()
    return tpl == "hermes" or tpl.startswith("hermes-")


def _is_opencode_template(name: str) -> bool:
    tpl = name.strip().lower()
    return tpl == "opencode" or tpl.startswith("opencode-")


def _default_hermes_commands(
    toolsets: list[str] | tuple[str, ...] = _DEFAULT_HERMES_TOOLSETS,
) -> list[str]:
    cleaned = [str(t).strip() for t in toolsets]
    if any(not t or not _TOOLSET_NAME_RE.fullmatch(t) for t in cleaned):
        raise RouterValidationError(f"Invalid HERMES_TOOLSETS: {toolsets!r}")
    toolsets_literal = json.dumps(json.dumps(cleaned))
    script = (
        "set -eu; "
        "export HOME=/workspace HERMES_HOME=/workspace/.hermes; "
        'mkdir -p "$HERMES_HOME"; '
        "python3 -c 'import os, re, string; "
        's = string.Template(open("/opt/hermes/config.yaml.tmpl", encoding="utf-8").read()).substitute(os.environ); '
        's = re.sub(r"(?m)^([ \\t]*api_server:[ \\t]*)\\[\\][ \\t]*$", r"\\g<1>" + ' + toolsets_literal + ", s); "
        's = re.sub(r"(?m)^([ \\t]*port:[ \\t]*)80[ \\t]*$", r"\\g<1>" + os.environ.get("API_SERVER_PORT", "8080"), s); '
        'open(os.path.join(os.environ["HERMES_HOME"], "config.yaml"), "w", encoding="utf-8").write(s)\'; '
        '[ -f "$HOME/AGENTS.md" ] || [ ! -f /opt/hermes/hermes-persona.md ] || cp /opt/hermes/hermes-persona.md "$HOME/AGENTS.md"; '
        'touch "${WARMUP_DONE_FILE:-/tmp/agent-warmup-done}"; '
        "exec hermes gateway run"
    )
    return ["/bin/sh", "-c", script]


def _default_opencode_commands() -> list[str]:
    """Build single-line AX Task startup command for OpenCode under /workspace."""
    script = (
        "set -eu; "
        "export HOME=/workspace "
        "XDG_DATA_HOME=/workspace/.local/share "
        "XDG_CONFIG_HOME=/workspace/.config "
        "XDG_STATE_HOME=/workspace/.local/state "
        "XDG_CACHE_HOME=/workspace/.cache "
        "OPENCODE_CONFIG=/workspace/.config/opencode/opencode.json "
        "OPENCODE_SESSIONS_FILE=/workspace/.opencode-sessions.json; "
        'mkdir -p "$(dirname "$OPENCODE_CONFIG")" "$XDG_DATA_HOME" "$XDG_STATE_HOME" "$XDG_CACHE_HOME"; '
        'if [ -f /opt/opencode/adapter.py ] && [ -f /opt/opencode/opencode.json.tmpl ]; then '
        'python3 -c \'import json, os; '
        't = open("/opt/opencode/opencode.json.tmpl", encoding="utf-8").read(); '
        'm = json.dumps(os.environ.get("MODEL_NAME", "Qwen/Qwen3-32B"))[1:-1]; '
        't = t.replace("${MODEL_NAME}", m).replace("${CONTEXT_LENGTH}", os.environ.get("CONTEXT_LENGTH", "65536")).replace("${MAX_TOKENS}", os.environ.get("MAX_TOKENS", "4096")); '
        'json.loads(t); open(os.environ["OPENCODE_CONFIG"], "w", encoding="utf-8").write(t)\'; '
        'opencode serve --hostname "${OPENCODE_HOST:-127.0.0.1}" --port "${OPENCODE_PORT:-4096}" & '
        'OP_PID=$!; '
        'exec python3 /opt/opencode/adapter.py --opencode-pid "$OP_PID"; '
        "else "
        'exec opencode serve --hostname 0.0.0.0 --port "${API_SERVER_PORT:-8080}"; '
        "fi"
    )
    return ["/bin/sh", "-c", script]


def render_ax_task_yaml(
    *,
    atespace: str,
    task_name: str,
    ate_template: str,
    gateway_name: str = "",
    commands: list[str] | tuple[str, ...] = (),
    env: list[tuple[str, str]] = (),
) -> str:
    """Render a minimal ax.io/v1alpha1 Task manifest without requiring PyYAML."""
    lines = [
        "apiVersion: ax.io/v1alpha1",
        "kind: Task",
        "metadata:",
        f"  name: {json.dumps(task_name)}",
        f"  atespace: {json.dumps(atespace)}",
        "spec:",
        "  profile:",
        "    ateTemplate:",
        f"      name: {json.dumps(ate_template)}",
    ]
    if gateway_name:
        lines.extend(["  gateway:", f"    name: {json.dumps(gateway_name)}"])
    if commands:
        lines.append("  commands:")
        for arg in commands:
            lines.append(f"    - {json.dumps(arg)}")
    if env:
        lines.append("  env:")
        for k, v in env:
            lines.append(f"    - name: {json.dumps(k)}")
            lines.append(f"      value: {json.dumps(v)}")
    return "\n".join(lines) + "\n"


class _CaseInsensitiveHeaders:
    def __init__(self, items: list[tuple[str, str]]) -> None:
        self._data: dict[str, str] = {}
        for k, v in items:
            self._data[k.lower()] = v

    def get(self, key: str, default: str | None = None) -> str | None:
        return self._data.get(key.lower(), default)


async def _read_http_head(reader: asyncio.StreamReader, deadline: float) -> tuple[int, _CaseInsensitiveHeaders]:
    async def _readline() -> bytes:
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise asyncio.TimeoutError()
        line = await asyncio.wait_for(reader.readline(), timeout=rem)
        if not line:
            raise ConnectionError("Unexpected EOF reading HTTP response")
        return line

    status_line = (await _readline()).decode("latin-1").rstrip("\r\n")
    parts = status_line.split(" ", 2)
    if len(parts) < 2 or not parts[0].upper().startswith("HTTP/"):
        raise ConnectionError(f"Malformed HTTP status line: {status_line!r}")
    try:
        status = int(parts[1])
    except ValueError as exc:
        raise ConnectionError(f"Invalid HTTP status code: {status_line!r}") from exc
    items: list[tuple[str, str]] = []
    while True:
        line = (await _readline()).decode("latin-1").rstrip("\r\n")
        if not line:
            break
        if ":" in line:
            k, v = line.split(":", 1)
            items.append((k.strip(), v.strip()))
    return status, _CaseInsensitiveHeaders(items)


class _ConnectBodyReader:
    """Minimal StreamReader adapter exposing iter_any() for iter_sse_frames()."""

    def __init__(self, reader: asyncio.StreamReader, headers: _CaseInsensitiveHeaders, deadline: float) -> None:
        self._reader = reader
        self._headers = headers
        self._deadline = deadline

    def _rem(self) -> float:
        rem = self._deadline - time.monotonic()
        if rem <= 0:
            raise asyncio.TimeoutError()
        return rem

    async def iter_any(self) -> AsyncIterator[bytes]:
        te = self._headers.get("transfer-encoding") or ""
        codings = [c.strip().lower() for c in te.split(",") if c.strip()]
        if codings and codings[-1] == "chunked":
            while True:
                line = await asyncio.wait_for(self._reader.readline(), timeout=self._rem())
                if not line:
                    raise ConnectionError("Unexpected EOF in chunked response")
                size_str = line.split(b";", 1)[0].strip()
                try:
                    size = int(size_str, 16)
                except ValueError as exc:
                    raise ConnectionError(f"Invalid chunk size: {size_str!r}") from exc
                if size < 0:
                    raise ConnectionError(f"Invalid chunk size: {size_str!r}")
                if size == 0:
                    while True:
                        trailer = await asyncio.wait_for(self._reader.readline(), timeout=self._rem())
                        if not trailer or trailer in (b"\r\n", b"\n"):
                            break
                    break
                try:
                    data = await asyncio.wait_for(self._reader.readexactly(size), timeout=self._rem())
                    crlf = await asyncio.wait_for(self._reader.readexactly(2), timeout=self._rem())
                except asyncio.IncompleteReadError as exc:
                    raise ConnectionError("Unexpected EOF in chunked response") from exc
                if crlf != b"\r\n":
                    raise ConnectionError(f"Invalid chunk terminator: {crlf!r}")
                yield data
            return
        cl_raw = self._headers.get("content-length")
        if cl_raw is not None:
            try:
                remaining = int(cl_raw)
            except ValueError as exc:
                raise ConnectionError(f"Invalid Content-Length: {cl_raw!r}") from exc
            if remaining < 0:
                raise ConnectionError(f"Invalid Content-Length: {cl_raw!r}")
            while remaining > 0:
                chunk = await asyncio.wait_for(self._reader.read(min(65536, remaining)), timeout=self._rem())
                if not chunk:
                    raise ConnectionError("Unexpected EOF before Content-Length satisfied")
                remaining -= len(chunk)
                yield chunk
            return
        while True:
            chunk = await asyncio.wait_for(self._reader.read(65536), timeout=self._rem())
            if not chunk:
                break
            yield chunk


class _ConnectResponse:
    def __init__(self, status: int, headers: _CaseInsensitiveHeaders, content: _ConnectBodyReader) -> None:
        self.status = status
        self.headers = headers
        self.content = content

    async def read(self) -> bytes:
        buf = bytearray()
        async for chunk in self.content.iter_any():
            buf.extend(chunk)
        return bytes(buf)

    async def text(self) -> str:
        return (await self.read()).decode("utf-8", errors="replace")


class _ConnectPostContext:
    """Async context manager executing POST over an atenet-router HTTP CONNECT tunnel."""

    def __init__(
        self,
        proxy_url: str,
        *,
        actor_name: str,
        actor_port: int,
        atespace: str,
        path: str,
        json_body: dict[str, Any],
        headers: dict[str, str],
        ssl_param: ssl.SSLContext | bool,
        timeout: float,
    ) -> None:
        self._proxy_url = proxy_url
        self._actor_name = actor_name
        self._actor_port = actor_port
        self._atespace = atespace
        self._path = path
        self._json_body = json_body
        self._headers = headers
        self._ssl_param = ssl_param
        self._timeout = timeout
        self._writer: asyncio.StreamWriter | None = None

    async def __aenter__(self) -> _ConnectResponse:
        deadline = time.monotonic() + self._timeout
        parsed = urlsplit(self._proxy_url)
        host = parsed.hostname
        if not host:
            raise RouterValidationError(f"Invalid ROUTER_CONNECT_URL: {self._proxy_url!r}")
        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        ssl_arg: ssl.SSLContext | bool | None = self._ssl_param if parsed.scheme == "https" else None
        open_kwargs: dict[str, Any] = {}
        if ssl_arg:
            open_kwargs["server_hostname"] = host
        rem = deadline - time.monotonic()
        if rem <= 0:
            raise asyncio.TimeoutError()
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port, ssl=ssl_arg, **open_kwargs),
            timeout=rem,
        )
        self._writer = writer
        try:
            dest = f"{self._actor_name}:{self._actor_port}"
            connect_req = (
                f"CONNECT {dest} HTTP/1.1\r\n"
                f"Host: {dest}\r\n"
                f"ate-target-actor: {self._atespace}/{self._actor_name}\r\n"
                "\r\n"
            ).encode("latin-1")
            writer.write(connect_req)
            await asyncio.wait_for(writer.drain(), timeout=max(0.001, deadline - time.monotonic()))
            connect_status, connect_headers = await _read_http_head(reader, deadline)
            if not (200 <= connect_status < 300):
                return _ConnectResponse(connect_status, connect_headers, _ConnectBodyReader(reader, connect_headers, deadline))

            body_bytes = json.dumps(self._json_body, separators=(",", ":")).encode("utf-8")
            req_lines = [
                f"POST {self._path} HTTP/1.1",
                f"Host: {dest}",
                f"Content-Length: {len(body_bytes)}",
                "Connection: close",  # Close per request to avoid reusing stale CONNECT tunnels across actor suspends.
            ]
            for k, v in self._headers.items():
                if "\r" in k or "\n" in k or "\r" in v or "\n" in v:
                    raise RouterValidationError(f"Invalid header control character in {k!r}")
                if k.lower() in ("host", "content-length", "connection"):
                    continue
                req_lines.append(f"{k}: {v}")
            inner_head = ("\r\n".join(req_lines) + "\r\n\r\n").encode("latin-1")
            writer.write(inner_head + body_bytes)
            await asyncio.wait_for(writer.drain(), timeout=max(0.001, deadline - time.monotonic()))
            status, resp_headers = await _read_http_head(reader, deadline)
            return _ConnectResponse(status, resp_headers, _ConnectBodyReader(reader, resp_headers, deadline))
        except BaseException:
            await self.__aexit__(None, None, None)
            raise

    async def __aexit__(self, _exc_type: Any, _exc: Any, _tb: Any) -> None:
        if self._writer is not None:
            writer = self._writer
            self._writer = None
            try:
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), timeout=5.0)
            except Exception:
                pass


class AXController(ActorController):
    """Manages AX (ax.io/v1alpha1) Task lifecycle via the `ax` CLI."""

    retry_statuses: tuple[int, ...] = (502, 503, 504)
    starts_running_on_create: bool = True

    def __init__(
        self,
        config: RouterConfig,
        *,
        ax_config: AXConfig | None = None,
        command_timeout: float | None = None,
    ) -> None:
        resolved_ax = ax_config if ax_config is not None else AXConfig.from_env()
        effective_timeout = resolved_ax.command_timeout if command_timeout is None else command_timeout
        if not math.isfinite(effective_timeout) or effective_timeout <= 0:
            raise RouterValidationError(f"AX command timeout must be finite and > 0, got {effective_timeout!r}")
        super().__init__(config, command_timeout=effective_timeout)
        self._ax_cfg = resolved_ax

    @property
    def tls_target_url(self) -> str:
        if self._ax_cfg.actor_port != 80:
            return self._ax_cfg.connect_base_url(self._cfg.router_base_url)
        return self._cfg.router_base_url

    def open_chat_post(
        self,
        http: aiohttp.ClientSession,
        *,
        actor_name: str,
        path: str,
        json_body: dict[str, Any],
        headers: dict[str, str],
        ssl_param: ssl.SSLContext | bool,
        timeout: float,
    ) -> Any:
        if self._ax_cfg.actor_port != 80:
            return _ConnectPostContext(
                self._ax_cfg.connect_base_url(self._cfg.router_base_url),
                actor_name=actor_name,
                actor_port=self._ax_cfg.actor_port,
                atespace=self._cfg.atespace,
                path=path,
                json_body=json_body,
                headers=headers,
                ssl_param=ssl_param,
                timeout=timeout,
            )
        return super().open_chat_post(
            http,
            actor_name=actor_name,
            path=path,
            json_body=json_body,
            headers=headers,
            ssl_param=ssl_param,
            timeout=timeout,
        )

    async def _run_ax(
        self,
        subargs: list[str],
        *,
        stdin_text: str | None = None,
        ignore_exists: bool = False,
    ) -> tuple[str, bool]:
        argv = [self._ax_cfg.ax_bin]
        if self._ax_cfg.ax_server_url:
            argv.extend(["--server", self._ax_cfg.ax_server_url])
        proc = await asyncio.create_subprocess_exec(
            *(argv + subargs),
            stdin=asyncio.subprocess.PIPE if stdin_text is not None else None,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        payload = stdin_text.encode("utf-8") if stdin_text is not None else None
        try:
            stdout, stderr = await asyncio.wait_for(proc.communicate(input=payload), timeout=self._timeout)
        except asyncio.TimeoutError as exc:
            proc.kill()
            await proc.wait()
            raise SubstrateCommandError(f"ax timed out after {self._timeout:.0f}s") from exc
        out = stdout.decode("utf-8", errors="replace")
        err = stderr.decode("utf-8", errors="replace").strip()
        if proc.returncode != 0:
            msg = err or out.strip()
            low = msg.lower()
            if ignore_exists and ("already exists" in low or "alreadyexists" in low):
                return out, True
            raise SubstrateCommandError(f"ax exited {proc.returncode}: {msg}")
        return out, False

    async def list_actor_templates(self) -> list[str]:
        return list(self._cfg.actor_templates or (self._cfg.actor_template,))

    async def create_actor(self, actor_name: str, *, actor_template: str) -> None:
        if self._cfg.local_demo_mode:
            return
        if not _ACTOR_NAME_RE.fullmatch(actor_name):
            raise RouterValidationError(f"Invalid actor_name: {actor_name!r}")
        if not _K8S_NAME_RE.fullmatch(actor_template):
            raise RouterValidationError(f"Invalid actor_template: {actor_template!r}")
        commands: list[str] | tuple[str, ...] = self._ax_cfg.ax_task_commands
        env: list[tuple[str, str]] = []
        if not commands and self._ax_cfg.actor_port != 80:
            if _is_hermes_template(actor_template):
                commands = _default_hermes_commands(self._ax_cfg.hermes_toolsets)
                env = [
                    ("HOME", "/workspace"),
                    ("HERMES_HOME", "/workspace/.hermes"),
                    ("API_SERVER_PORT", str(self._ax_cfg.actor_port)),
                ]
            elif _is_opencode_template(actor_template):
                commands = _default_opencode_commands()
                env = [
                    ("HOME", "/workspace"),
                    ("XDG_DATA_HOME", "/workspace/.local/share"),
                    ("XDG_CONFIG_HOME", "/workspace/.config"),
                    ("XDG_STATE_HOME", "/workspace/.local/state"),
                    ("XDG_CACHE_HOME", "/workspace/.cache"),
                    ("OPENCODE_CONFIG", "/workspace/.config/opencode/opencode.json"),
                    ("OPENCODE_SESSIONS_FILE", "/workspace/.opencode-sessions.json"),
                    ("API_SERVER_PORT", str(self._ax_cfg.actor_port)),
                ]
        if self._ax_cfg.ai_gateway != "none":
            if self._ax_cfg.model_base_url:
                env.append(("MODEL_BASE_URL", self._ax_cfg.model_base_url))
            gw_key = self._ax_cfg.resolve_ai_gateway_api_key()
            if gw_key:
                env.append(("OPENAI_API_KEY", gw_key))
                env.append(("AI_GATEWAY_API_KEY", gw_key))
        manifest = render_ax_task_yaml(
            atespace=self._cfg.atespace,
            task_name=actor_name,
            ate_template=actor_template,
            gateway_name=self._ax_cfg.ax_gateway_name,
            commands=commands,
            env=env,
        )
        await self._run_ax(
            [self._ax_cfg.ax_apply_cmd, "-a", self._cfg.atespace, "-f", "-"],
            stdin_text=manifest,
            ignore_exists=True,
        )
        # Always resume (even when the Task already existed) so a crash between create and
        # resume cannot leave the actor idle without a task push; ResumeTask is idempotent.
        await self._run_ax(["resume", "task", actor_name, "-a", self._cfg.atespace])

    async def apply_egress_policy(self, actor_name: str, policy_path: str) -> None:
        # Egress is bound declaratively via spec.gateway on the AX Task.
        return

    async def suspend_actor(self, actor_name: str) -> None:
        if self._cfg.local_demo_mode:
            self.suspended_actors.append(actor_name)
            return
        if not _ACTOR_NAME_RE.fullmatch(actor_name):
            raise RouterValidationError(f"Invalid actor_name: {actor_name!r}")
        await self._run_ax(["suspend", "task", actor_name, "-a", self._cfg.atespace])
