# syntax=docker/dockerfile:1
# Task image: every task Pod of the eurosat_scenes job runs in it.
ARG AAICLICK_VERSION
FROM ghcr.io/kolodkin/aaiclick:v${AAICLICK_VERSION}

USER root
# rasterio's bundled GDAL links libexpat, which the slim base image lacks.
RUN apt-get update && apt-get install -y --no-install-recommends libexpat1 && rm -rf /var/lib/apt/lists/*
COPY --from=ghcr.io/astral-sh/uv:0.11.30 /uv /usr/local/bin/uv
# The project's dependencies from pyproject.toml (no lockfile: the latest that fit), CPU-only torch
# from its index, into the base image's Python. The aaiclick group is not read, so the base
# image's aaiclick (the chart's version) stays.
# Behind a TLS-inspecting proxy, eurosat_scenes.sh passes $SSL_CERT_FILE as build secret "ca".
RUN --mount=type=secret,id=ca,target=/etc/ssl/certs/ca-certificates.crt,required=false \
    --mount=type=bind,source=pyproject.toml,target=/tmp/project/pyproject.toml \
    SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt \
    uv pip install --system --no-cache -r /tmp/project/pyproject.toml
USER aaiclick

COPY --chown=aaiclick eurosat_scenes /home/aaiclick/app/eurosat_scenes
ENV PYTHONPATH=/home/aaiclick/app
