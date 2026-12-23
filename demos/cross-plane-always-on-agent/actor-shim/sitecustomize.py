# SPDX-License-Identifier: Apache-2.0
"""Auto-activate the CPO mid-LLM suspend retry hook when mounted on PYTHONPATH.

Mounted read-only at `/opt/cpo-shim` alongside `cpo_retry_hook.py` in Agent
Substrate and AX sandboxes (`hermes-ax` and `opencode-ax`):
  - For Hermes (`httpx`-based OpenAI SDK), Python imports `sitecustomize` on
    startup and installs `cpo_retry_hook.install_httpx_cpo_hook()` whenever
    `CPO_RETRY_ENABLED=true` and `MODEL_BASE_URL` (or `CPO_URL`) is set.
  - For OpenCode (`adapter.py` `aiohttp` loopback proxy), `/opt/cpo-shim` on
    `PYTHONPATH` exposes `cpo_retry_hook.aiohttp_post_with_cpo_retry()` while
    skipping `httpx` patching cleanly if `httpx` is not installed in the image.
"""

from __future__ import annotations

from collections.abc import Mapping
import importlib.util
import os


_TRUTHY = frozenset({"1", "true", "yes", "on"})
_FALSY = frozenset({"0", "false", "no", "off"})


def _parse_opt_in(raw: str | None) -> bool:
    if raw is None:
        return False
    cleaned = raw.strip().lower()
    if not cleaned:
        return False
    if cleaned in _TRUTHY:
        return True
    if cleaned in _FALSY:
        return False
    raise ValueError(f"CPO_RETRY_ENABLED must be boolean, got {raw!r}")


def activate_from_env(env: Mapping[str, str] | None = None) -> bool:
    """Install the httpx CPO retry hook when explicitly opted in via env."""
    src = os.environ if env is None else env
    if not _parse_opt_in(src.get("CPO_RETRY_ENABLED")):
        return False
    if importlib.util.find_spec("httpx") is None:
        return False

    import cpo_retry_hook

    cfg = cpo_retry_hook.CPORetryConfig.from_env(src)
    return cpo_retry_hook.install_httpx_cpo_hook(cfg)


if __name__ != "__main__":
    activate_from_env()
