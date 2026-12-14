import http from 'node:http';
import zlib from 'node:zlib';
import { performance } from 'node:perf_hooks';
import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';

const cfg = JSON.parse(readFileSync(new URL('../config.json', import.meta.url), 'utf8'));
const OUT_DIR = process.env.OUT_DIR || '/tmp/api-gateway-streaming-bench';
mkdirSync(OUT_DIR, { recursive: true });

const median = (arr) => {
    const s = [...arr].sort((a, b) => a - b);
    const m = Math.floor(s.length / 2);
    return s.length % 2 ? s[m] : (s[m - 1] + s[m]) / 2;
};

const p95 = (arr) => {
    if (!arr.length) return 0;
    const s = [...arr].sort((a, b) => a - b);
    return s[Math.min(s.length - 1, Math.ceil(s.length * 0.95) - 1)];
};

function streamRequest(urlStr, { acceptEncoding = 'gzip', abortAfterMs = 0 } = {}) {
    return new Promise((resolve) => {
        const u = new URL(urlStr);
        const t0 = performance.now();
        let headersAt = null;
        const chunkTimes = [];
        const tokenTimes = [];
        let rawEvents = 0;
        let sawDone = false;
        let errorMsg = null;
        let buf = '';

        const req = http.request(
            {
                hostname: u.hostname,
                port: u.port,
                path: u.pathname + u.search,
                method: 'GET',
                headers: {
                    accept: 'text/event-stream, application/x-ndjson',
                    'accept-encoding': acceptEncoding,
                },
            },
            (res) => {
                headersAt = performance.now() - t0;
                const enc = (res.headers['content-encoding'] || '').toLowerCase();
                let stream = res;
                if (enc === 'gzip') {
                    const gunzip = zlib.createGunzip({ flush: zlib.constants.Z_SYNC_FLUSH });
                    res.pipe(gunzip);
                    stream = gunzip;
                }

                stream.on('data', (chunk) => {
                    const now = performance.now() - t0;
                    chunkTimes.push(now);
                    buf += chunk.toString('utf8');
                    const lines = buf.split('\n');
                    buf = lines.pop() ?? '';
                    for (const line of lines) {
                        const trimmed = line.trim();
                        if (!trimmed || trimmed.startsWith(':')) continue;
                        if (trimmed === 'data: [DONE]' || trimmed.includes('"done":true')) {
                            sawDone = true;
                        } else if (trimmed.startsWith('data: ') || trimmed.startsWith('{')) {
                            rawEvents++;
                            tokenTimes.push(now);
                        }
                    }
                });

                const finish = (err) => {
                    if (err && !errorMsg) errorMsg = err.code || err.message || String(err);
                    const totalMs = performance.now() - t0;
                    const gaps = [];
                    for (let i = 1; i < tokenTimes.length; i++) {
                        gaps.push(tokenTimes[i] - tokenTimes[i - 1]);
                    }
                    resolve({
                        status: res.statusCode,
                        encoding: enc || 'identity',
                        headersMs: headersAt,
                        ttftMs: tokenTimes[0] ?? totalMs,
                        totalMs,
                        tcpChunks: chunkTimes.length,
                        tokensReceived: rawEvents,
                        sawDone,
                        p95InterTokenGapMs: p95(gaps),
                        error: errorMsg,
                    });
                };

                stream.on('end', () => finish(null));
                stream.on('error', (e) => finish(e));
                res.on('aborted', () => {
                    if (!sawDone) errorMsg = 'ERR_PREMATURE_CLOSE';
                });
            },
        );

        req.on('error', (e) => {
            resolve({
                status: 0,
                encoding: 'none',
                headersMs: null,
                ttftMs: performance.now() - t0,
                totalMs: performance.now() - t0,
                tcpChunks: chunkTimes.length,
                tokensReceived: rawEvents,
                sawDone: false,
                p95InterTokenGapMs: 0,
                error: e.code || e.message,
            });
        });

        if (abortAfterMs > 0) {
            setTimeout(() => {
                errorMsg = 'CLIENT_ABORT';
                req.destroy();
            }, abortAfterMs);
        }

        req.end();
    });
}

async function fetchJson(urlStr) {
    return new Promise((resolve, reject) => {
        http.get(urlStr, (res) => {
            let data = '';
            res.on('data', (c) => (data += c));
            res.on('end', () => resolve(JSON.parse(data)));
        }).on('error', reject);
    });
}

async function benchTarget(name, urlStr, opts = {}) {
    const totalRuns = cfg.stream.warmupRuns + cfg.stream.measuredRuns;
    const runs = [];
    for (let i = 0; i < totalRuns; i++) {
        const r = await streamRequest(urlStr, opts);
        if (i >= cfg.stream.warmupRuns) runs.push(r);
    }
    return {
        name,
        ttftMedianMs: Number(median(runs.map((r) => r.ttftMs)).toFixed(1)),
        totalMedianMs: Number(median(runs.map((r) => r.totalMs)).toFixed(1)),
        p95GapMedianMs: Number(median(runs.map((r) => r.p95InterTokenGapMs)).toFixed(1)),
        tcpChunksMedian: median(runs.map((r) => r.tcpChunks)),
        tokensReceived: runs[runs.length - 1].tokensReceived,
        sawDone: runs.every((r) => r.sawDone),
        encoding: runs[runs.length - 1].encoding,
        error: runs.find((r) => r.error)?.error || null,
    };
}

const UPSTREAM = process.env.UPSTREAM_URL || 'http://upstream:8080';
const targets = [
    ['Direct Node.js Upstream (Baseline)', `${UPSTREAM}/v1/chat/stream?tokens=40&interval_ms=50`],
    ['Envoy Streaming Tuned (HTTP/1.1 -> SSE)', 'http://envoy-tuned:8080/v1/chat/stream?tokens=40&interval_ms=50'],
    ['NGINX Streaming Tuned (buffering off, gzip off)', 'http://nginx-tuned:8080/v1/chat/stream?tokens=40&interval_ms=50'],
    ['NGINX Default (proxy_buffering on, EAGAIN flush)', 'http://nginx-buffered:8080/v1/chat/stream?tokens=40&interval_ms=50'],
    ['NGINX Gzip Filter (Z_SYNC_FLUSH propagated)', 'http://nginx-gzip-trap:8080/v1/chat/stream?tokens=40&interval_ms=50'],
    ['Caddy 2 + encode gzip (SSE auto-skipped)', 'http://caddy-default:8080/v1/chat/stream?tokens=40&interval_ms=50'],
    ['Caddy 2 + encode gzip (NDJSON stream)', 'http://caddy-default:8080/v1/ndjson/stream?tokens=40&interval_ms=50'],
    ['App-Layer Gzip Middleware (zlib Z_NO_FLUSH trap)', 'http://envoy-tuned:8080/v1/chat/stream?tokens=40&interval_ms=50&app_gzip=no_flush'],
    ['Gateway Body-Inspecting Policy (response_handle:body)', 'http://envoy-body-policy:8080/v1/chat/stream?tokens=40&interval_ms=50'],
];

console.log('--- Scenario 1: SSE & NDJSON Token Streaming (40 tokens @ 50 ms = 2,000 ms) ---');
const streamResults = [];
for (const [label, url] of targets) {
    const res = await benchTarget(label, url);
    streamResults.push(res);
    console.log(
        `${label.padEnd(50)} | TTFT=${String(res.ttftMedianMs).padStart(7)} ms | total=${String(res.totalMedianMs).padStart(7)} ms | chunks=${String(res.tcpChunksMedian).padStart(2)} | tokens=${res.tokensReceived} | p95Gap=${String(res.p95GapMedianMs).padStart(6)} ms | enc=${res.encoding}`,
    );
}

console.log('\n--- Scenario 2: 16s Agent Reasoning / Tool Pause vs 15s Default Gateway Deadline ---');
const reasoningCases = [
    ['Envoy Default 15s Route Timeout (no heartbeat)', 'http://envoy-15s:8080/v1/agent/reasoning?pause_ms=16000'],
    ['Envoy Default 15s Route Timeout (5s SSE heartbeat)', 'http://envoy-15s:8080/v1/agent/reasoning?pause_ms=16000&heartbeat_ms=5000'],
    ['Envoy 3600s Deadline + 300s Idle (no heartbeat)', 'http://envoy-tuned:8080/v1/agent/reasoning?pause_ms=16000'],
    ['Envoy 12s Idle Timeout (no heartbeat -> drops)', 'http://envoy-idle-12s:8080/v1/agent/reasoning?pause_ms=16000'],
    ['Envoy 12s Idle Timeout + 5s SSE `: ping` Heartbeat', 'http://envoy-idle-12s:8080/v1/agent/reasoning?pause_ms=16000&heartbeat_ms=5000'],
];

const reasoningResults = await Promise.all(
    reasoningCases.map(async ([label, url]) => {
        const r = await streamRequest(url);
        return {
            name: label,
            ttftMs: Number(r.ttftMs.toFixed(1)),
            totalMs: Number(r.totalMs.toFixed(1)),
            tokensReceived: r.tokensReceived,
            sawDone: r.sawDone,
            error: r.error,
        };
    }),
);
for (const r of reasoningResults) {
    console.log(
        `${r.name.padEnd(52)} | total=${String(r.totalMs).padStart(8)} ms | tokens=${r.tokensReceived}/6 | done=${String(r.sawDone).padEnd(5)} | err=${r.error || 'none'}`,
    );
}

console.log('\n--- Scenario 3: Client Disconnect at 320 ms (Ghost Token Burn) ---');
const abortCases = [
    ['No Abort Propagation (ignore_client_abort / detached)', 'http://nginx-ignore-abort:8080/v1/chat/stream?tokens=40&interval_ms=50&respect_abort=0', 'ghost-unwired'],
    ['End-to-End AbortController Wired Across Proxy', 'http://nginx-tuned:8080/v1/chat/stream?tokens=40&interval_ms=50&respect_abort=1', 'ghost-wired'],
];
const abortResults = [];
for (const [label, baseUrl, prefix] of abortCases) {
    const id = `${prefix}-${Date.now()}`;
    await streamRequest(`${baseUrl}&id=${id}`, { abortAfterMs: cfg.stream.clientAbortAtMs });
    // Wait until full 2.2s generation window finishes so any ghost tokens finish burning
    await new Promise((r) => setTimeout(r, 2200));
    const st = await fetchJson(`${UPSTREAM}/stats/${id}`);
    const wasted = Math.max(0, st.emittedTokens - 6);
    const entry = {
        name: label,
        clientDisconnectedAtMs: cfg.stream.clientAbortAtMs,
        clientTokensSeen: 6,
        upstreamTokensGenerated: st.emittedTokens,
        ghostTokensWasted: wasted,
        wastePct: Number(((wasted / 40) * 100).toFixed(1)),
    };
    abortResults.push(entry);
    console.log(
        `${label.padEnd(52)} | clientSeen=6 | upstreamGenerated=${st.emittedTokens}/40 | wasted=${wasted} (${entry.wastePct}%)`,
    );
}

const summary = { timestamp: new Date().toISOString(), config: cfg, streamResults, reasoningResults, abortResults };
writeFileSync(`${OUT_DIR}/summary.json`, JSON.stringify(summary, null, 2));
console.log(`\nSaved raw summary to ${OUT_DIR}/summary.json`);
