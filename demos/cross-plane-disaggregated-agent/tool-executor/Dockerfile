# SPDX-License-Identifier: Apache-2.0
# Multi-stage build for the Topology 2 async tool-executor service.
#
# Build from repository root:
#   docker build -f demos/cross-plane-disaggregated-agent/tool-executor/Dockerfile \
#     -t "${IMAGE_REGISTRY}/topo2-tool-executor:${IMAGE_TAG}" .
FROM golang:1.23-alpine AS builder

WORKDIR /src
COPY shared/go/tracelab ./shared/go/tracelab
COPY demos/cross-plane-disaggregated-agent/go.mod ./demos/cross-plane-disaggregated-agent/
COPY demos/cross-plane-disaggregated-agent/tool-executor ./demos/cross-plane-disaggregated-agent/tool-executor

WORKDIR /src/demos/cross-plane-disaggregated-agent
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" \
    -o /out/tool-executor \
    ./tool-executor

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/tool-executor /usr/local/bin/tool-executor

USER 10001:10001

ENV TOOL_EXECUTOR_ADDR=:8080 \
    ATESPACE=topo2-agent \
    ATENET_URL=https://atenet-router.ate-system.svc:443 \
    ROUTER_CERT_DIR=/run/router-client \
    STATELESS_POOL_URL="" \
    ATE_BRIDGE_URL="" \
    ATE_TOKEN_FILE=/var/run/ate/token

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/tool-executor"]
