# SPDX-License-Identifier: Apache-2.0
"""Topology 2 ADK Agent wired directly to llm-d EPP and ate-env native MCP."""

from __future__ import annotations

import os

from google.adk.agents import LlmAgent
from google.adk.models.lite_llm import LiteLlm
from google.adk.tools.mcp_tool import MCPToolset
from google.adk.tools.mcp_tool.mcp_session_manager import StreamableHTTPConnectionParams

LLM_API_BASE = os.environ.get(
    "LLM_API_BASE",
    "http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1",
).rstrip("/")
LLM_MODEL = os.environ.get("LLM_MODEL", "openai/Qwen/Qwen3-32B")
LLM_API_KEY = os.environ.get("LLM_API_KEY", "dummy")

ATE_ENV_URL = os.environ.get(
    "ATE_ENV_URL",
    "http://ate-env-api.ate-env.svc.cluster.local:7777",
).rstrip("/")
ENV_ID = os.environ.get("ENV_ID", "topo2-sandbox")
MCP_URL = os.environ.get(
    "MCP_URL",
    f"{ATE_ENV_URL}/v1alpha/envs/{ENV_ID}/mcp",
)
TOOL_TIMEOUT_S = float(os.environ.get("TOOL_TIMEOUT_S", "120"))

root_agent = LlmAgent(
    name="topo2_coding_agent",
    model=LiteLlm(
        model=LLM_MODEL,
        api_base=LLM_API_BASE,
        api_key=LLM_API_KEY,
        extra_body={"chat_template_kwargs": {"enable_thinking": False}},
    ),
    description=(
        "Topology 2 Split-Plane Coding Agent backed directly by upstream llm-d "
        "inference and Agent Substrate Environment (ate-env) native MCP tools."
    ),
    instruction=(
        "You are a Topology 2 Autonomous Coding Agent running on Kubernetes. "
        "Use the `ate-env` MCP tools (`shell`, `read_file`, `write_file`) to "
        "execute commands and edit or inspect files inside the remote gVisor "
        "sandbox environment, and report exact outputs clearly."
    ),
    tools=[
        MCPToolset(
            connection_params=StreamableHTTPConnectionParams(
                url=MCP_URL,
                timeout=TOOL_TIMEOUT_S,
            ),
        )
    ],
)
