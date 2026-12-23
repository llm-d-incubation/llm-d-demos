# SPDX-License-Identifier: Apache-2.0
# google/adk-web (Apache-2.0) running topo2_agent backed directly by upstream
# llm-d EPP and upstream agent-substrate/env (`ate-env`) Streamable HTTP MCP.
#
# Build from demos/disaggregated-coding-agent/:
#   docker build -f frontends/adk-web/Dockerfile \
#     -t "${IMAGE_REGISTRY}/topo2-adk-web:${IMAGE_TAG}" frontends/adk-web
FROM python:3.12-slim

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd -g 10001 nonroot \
    && useradd -u 10001 -g 10001 -m -s /sbin/nologin nonroot

RUN pip install --no-cache-dir \
    "google-adk[mcp]==2.17.1" \
    "litellm==1.106.2"

WORKDIR /app
COPY topo2_agent /app/agents/topo2_agent
RUN chown -R 10001:10001 /app

USER 10001:10001

ENV LLM_API_BASE=http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80/v1 \
    LLM_MODEL=openai/Qwen/Qwen3-32B \
    LLM_API_KEY=dummy \
    ATE_ENV_URL=http://ate-env-api.ate-env.svc.cluster.local:7777 \
    ENV_ID=topo2-sandbox \
    TOOL_TIMEOUT_S=120 \
    PYTHONUNBUFFERED=1

EXPOSE 8000

CMD ["adk", "web", "--host", "0.0.0.0", "--port", "8000", "/app/agents"]
