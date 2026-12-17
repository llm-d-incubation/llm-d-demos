# SPDX-License-Identifier: Apache-2.0
# Multi-stage build for the Topology 2 Inference Gateway Adapter (bridging
# callers to llm-d EPP / vLLM via SSE streaming and HTTP).
#
# Build from repository root:
#   docker build -f demos/cross-plane-disaggregated-agent/infer-gateway/Dockerfile \
#     -t "${IMAGE_REGISTRY}/topo2-infer-gateway:${IMAGE_TAG}" .
FROM golang:1.23-alpine AS builder

WORKDIR /src
COPY shared/go/tracelab ./shared/go/tracelab
COPY demos/cross-plane-disaggregated-agent/go.mod ./demos/cross-plane-disaggregated-agent/
COPY demos/cross-plane-disaggregated-agent/infer-gateway ./demos/cross-plane-disaggregated-agent/infer-gateway

WORKDIR /src/demos/cross-plane-disaggregated-agent
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" \
    -o /out/infer-gateway \
    ./infer-gateway

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/infer-gateway /usr/local/bin/infer-gateway

USER 10001:10001

ENV INFER_GATEWAY_ADDR=:8080 \
    DIRECT_STREAM_URL=http://agent-substrate-epp.llm-d-agent-substrate.svc.cluster.local:80 \
    DEFAULT_MODEL=Qwen/Qwen3-32B

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/infer-gateway"]
