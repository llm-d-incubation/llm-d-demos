# SPDX-License-Identifier: Apache-2.0
# Benchmark driver container for Topology 2 live GKE capacity sweeps.
#
# Build from repository root:
#   docker build -f demos/cross-plane-disaggregated-agent/bench/Dockerfile \
#     -t "${IMAGE_REGISTRY}/topo2-bench-driver:${IMAGE_TAG}" .
FROM python:3.12-slim

RUN pip install --no-cache-dir aiohttp \
    && useradd --uid 10001 --create-home --shell /bin/sh bench

WORKDIR /app
COPY demos/cross-plane-disaggregated-agent/bench/run_live_gke_topo2_bench.py /app/run_live_gke_topo2_bench.py

USER 10001:10001

ENTRYPOINT []
CMD ["sleep", "infinity"]
