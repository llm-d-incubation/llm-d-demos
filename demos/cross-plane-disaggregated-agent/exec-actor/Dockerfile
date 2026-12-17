# SPDX-License-Identifier: Apache-2.0
# Multi-stage build for topo2-exec-actor (runs as both gVisor ActorTemplate and
# optional stateless pool Deployment).
#
# Build from repository root:
#   docker build -f demos/cross-plane-disaggregated-agent/exec-actor/Dockerfile \
#     -t "${IMAGE_REGISTRY}/topo2-exec-actor:${IMAGE_TAG}" .
FROM golang:1.23-alpine AS builder

WORKDIR /src
COPY shared/go/tracelab ./shared/go/tracelab
COPY demos/cross-plane-disaggregated-agent/go.mod ./demos/cross-plane-disaggregated-agent/
COPY demos/cross-plane-disaggregated-agent/exec-actor ./demos/cross-plane-disaggregated-agent/exec-actor

WORKDIR /src/demos/cross-plane-disaggregated-agent
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" \
    -o /out/exec-actor \
    ./exec-actor

# Runtime includes /bin/sh and python3 so gVisor actors execute real workspace
# shell and Python tool commands.
FROM python:3.12-slim

RUN useradd --uid 10001 --create-home --shell /bin/sh actor \
    && mkdir -p /workspace \
    && chown -R 10001:10001 /workspace

COPY --from=builder /out/exec-actor /usr/local/bin/exec-actor

USER 10001:10001
WORKDIR /workspace

ENV EXEC_ACTOR_ADDR=:80 \
    EXEC_ACTOR_READY_ADDR=:8081 \
    EXEC_ACTOR_MODE=actor \
    WORKSPACE_DIR=/workspace

EXPOSE 80 8081 8080

ENTRYPOINT ["/usr/local/bin/exec-actor"]
