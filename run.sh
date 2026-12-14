#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
OUT_DIR="${OUT_DIR:-/tmp/api-gateway-streaming-bench}"
NET="streaming-bench-net"

NODE_IMG="node:24-alpine"
NGINX_IMG="nginx:1.27-alpine"
ENVOY_IMG="envoyproxy/envoy:v1.33-latest"
CADDY_IMG="caddy:2.9-alpine"

CONTAINERS=(
    upstream
    nginx-buffered
    nginx-gzip-trap
    nginx-tuned
    nginx-ignore-abort
    envoy-15s
    envoy-tuned
    envoy-idle-12s
    envoy-body-policy
    caddy-default
)

cleanup() {
    for c in "${CONTAINERS[@]}"; do
        docker rm -f "$c" >/dev/null 2>&1 || true
    done
    docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT

cleanup
mkdir -p "$OUT_DIR"
docker network create "$NET" >/dev/null

echo "Pulling pinned images if missing..."
for img in "$NODE_IMG" "$NGINX_IMG" "$ENVOY_IMG" "$CADDY_IMG"; do
    docker image inspect "$img" >/dev/null 2>&1 || docker pull -q "$img" >/dev/null
done

echo "Starting mock LLM/agent upstream and proxy variants..."
docker run -d --name upstream --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/upstream:/app:ro" -w /app "$NODE_IMG" node server.mjs >/dev/null

docker run -d --name nginx-buffered --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/configs/nginx/buffered.conf:/etc/nginx/nginx.conf:ro" "$NGINX_IMG" >/dev/null

docker run -d --name nginx-gzip-trap --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/configs/nginx/gzip-trap.conf:/etc/nginx/nginx.conf:ro" "$NGINX_IMG" >/dev/null

docker run -d --name nginx-tuned --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/configs/nginx/streaming-tuned.conf:/etc/nginx/nginx.conf:ro" "$NGINX_IMG" >/dev/null

docker run -d --name nginx-ignore-abort --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/configs/nginx/ignore-abort.conf:/etc/nginx/nginx.conf:ro" "$NGINX_IMG" >/dev/null

docker run -d --name envoy-15s --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/configs/envoy/envoy-default-15s.yaml:/etc/envoy/envoy.yaml:ro" \
    "$ENVOY_IMG" -c /etc/envoy/envoy.yaml --log-level warning >/dev/null

docker run -d --name envoy-tuned --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/configs/envoy/envoy-streaming-tuned.yaml:/etc/envoy/envoy.yaml:ro" \
    "$ENVOY_IMG" -c /etc/envoy/envoy.yaml --log-level warning >/dev/null

docker run -d --name envoy-idle-12s --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/configs/envoy/envoy-idle-12s.yaml:/etc/envoy/envoy.yaml:ro" \
    "$ENVOY_IMG" -c /etc/envoy/envoy.yaml --log-level warning >/dev/null

docker run -d --name envoy-body-policy --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/configs/envoy/envoy-body-policy.yaml:/etc/envoy/envoy.yaml:ro" \
    "$ENVOY_IMG" -c /etc/envoy/envoy.yaml --log-level warning >/dev/null

docker run -d --name caddy-default --network "$NET" --cpus=2 --memory=256m \
    -v "$ROOT/configs/caddy/Caddyfile:/etc/caddy/Caddyfile:ro" "$CADDY_IMG" >/dev/null

sleep 3

echo "Running streaming benchmark suite inside Docker network..."
docker run --rm --network "$NET" \
    -e OUT_DIR=/out \
    -v "$ROOT:/bench:ro" \
    -v "$OUT_DIR:/out" \
    -w /bench "$NODE_IMG" node client/measure.mjs
