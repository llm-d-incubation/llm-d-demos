# SPDX-License-Identifier: Apache-2.0
# Multi-stage build for the TraceLab-calibrated llm-d Router Predictor Proxy.
#
# Build from repository root (`llm-d-demos/`):
#   docker build -f demos/cross-plane-always-on-agent/router-plugin/Dockerfile \
#     -t your-registry.example.com/your-project/llmd-demos/router-predictor-proxy:latest .
#
# At runtime, mount the gzipped TraceLab replay corpus (replay_sessions.jsonl.gz,
# ~156 KiB, well under Kubernetes's 1 MiB ConfigMap etcd limit) at /etc/tracelab
# or override DATASET_PATH / --tracelab-path.
FROM golang:1.23-alpine AS builder

WORKDIR /src

COPY shared/go/tracelab ./shared/go/tracelab
COPY demos/cross-plane-always-on-agent/router-plugin/go.mod ./demos/cross-plane-always-on-agent/router-plugin/
COPY demos/cross-plane-always-on-agent/router-plugin ./demos/cross-plane-always-on-agent/router-plugin

WORKDIR /src/demos/cross-plane-always-on-agent/router-plugin
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
    -o /out/router-predictor-proxy \
    ./cmd/router-predictor-proxy

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/router-predictor-proxy /usr/local/bin/router-predictor-proxy

USER 10001:10001

ENV PORT=8086 \
    DATASET_PATH=/etc/tracelab/replay_sessions.jsonl.gz \
    MOCK_BACKEND=false \
    SUSPEND_THRESHOLD_MS=500 \
    KV_OFFLOAD_THRESHOLD_MS=1500 \
    KV_PREWARM_LEAD_MS=250

EXPOSE 8086

ENTRYPOINT ["/usr/local/bin/router-predictor-proxy"]
