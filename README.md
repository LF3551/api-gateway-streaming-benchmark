# API Gateway & Reverse Proxy Streaming Benchmark (SSE, NDJSON, Timeouts & Ghost Tokens)

Reproducible Docker benchmark measuring how API gateways and reverse proxies (**Envoy**, **NGINX**, and **Caddy**) affect real-time AI / LLM token streaming over **Server-Sent Events (`text/event-stream`)** and **Newline-Delimited JSON (`application/x-ndjson`)**.

Built for the companion engineering guide:
- English: [API Gateway Streaming for AI Agents: SSE, WebSockets, gRPC & Why Proxies Break Token Streams](https://www.alekseialeinikov.com/en/blog/topics/cloud/api-gateway-streaming-sse-websockets-grpc-ai-gateway)
- Deutsch: [API-Gateway-Streaming für KI-Agenten: SSE, WebSockets, gRPC und warum Proxys Token-Streams blockieren](https://www.alekseialeinikov.com/de/blog/topics/cloud/api-gateway-streaming-sse-websockets-grpc-ai-gateway-leitfaden)

## What It Measures

All containers run inside an isolated Docker bridge network (`--cpus=2 --memory=256m`) in front of an identical dependency-free Node.js (`node:24-alpine`) streaming upstream (`40` tokens emitted every `50 ms` = `2,000 ms` total stream, `1` warm-up run + median of `3` timed runs):

1. **Scenario 1 — Response & Compression Buffering (`TTFT` & Inter-Token Jitter):**
   - Direct Node.js upstream baseline (`text/event-stream`)
   - Envoy v1.33 streaming-tuned (`HTTP/1.1` → `SSE`)
   - NGINX 1.27 streaming-tuned (`proxy_buffering off`, `gzip off`, HTTP/1.1 keep-alive)
   - NGINX 1.27 default (`proxy_buffering on`, `EAGAIN`-paced flush behavior)
   - NGINX 1.27 `gzip` filter (`Z_SYNC_FLUSH` propagation on flushed upstream chunks)
   - Caddy 2.9 + `encode gzip` (`text/event-stream` vs `application/x-ndjson`)
   - App-layer `gzip` middleware without `Z_SYNC_FLUSH` (`zlib` `Z_NO_FLUSH` 16 KB deflate buffer trap)
   - Gateway payload-inspecting policy (`envoy.filters.http.lua` `response_handle:body()` full-body buffer trap)
2. **Scenario 2 — Reasoning / Tool-Call Pauses (`16 s` Silent Gap vs Route Deadline & Idle Timeouts):**
   - Envoy default `15 s` route `timeout` (matching Google Cloud API Gateway's default `15 s` HTTP `x-google-backend.deadline`) with and without `5 s` SSE `: ping\n\n` heartbeats
   - Envoy `3,600 s` route deadline + `12 s` `stream_idle_timeout` with and without `5 s` SSE `: ping\n\n` heartbeats
   - Envoy `3,600 s` route deadline + `300 s` `stream_idle_timeout`
3. **Scenario 3 — Client Disconnect & Upstream Ghost Token Burn:**
   - Client disconnects at `320 ms` (after `6` of `40` tokens) with detached / `proxy_ignore_client_abort on` vs end-to-end `AbortController` cancellation propagation.

## Structure

- `config.json` — pinned container images and stream parameters.
- `upstream/server.mjs` — mock OpenAI-compatible SSE & NDJSON streaming server with reasoning-pause and disconnect counters.
- `configs/nginx/` — `buffered.conf`, `gzip-trap.conf`, `streaming-tuned.conf`, `ignore-abort.conf`.
- `configs/envoy/` — `envoy-default-15s.yaml`, `envoy-streaming-tuned.yaml`, `envoy-idle-12s.yaml`.
- `configs/caddy/` — `Caddyfile`.
- `client/measure.mjs` — in-network measurement runner (`perf_hooks`).
- `run.sh` — self-contained orchestrator writing `summary.json` outside the repository to `/tmp/api-gateway-streaming-bench` (or `$OUT_DIR`).

## Run Locally

Requirements: Docker Engine / Docker Desktop.

```bash
chmod +x run.sh
./run.sh
```
