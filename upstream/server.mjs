import http from 'node:http';
import zlib from 'node:zlib';
import { URL } from 'node:url';

const PORT = Number(process.env.PORT || 8080);
const stats = new Map();

const sleep = (ms, signal) =>
    new Promise((resolve) => {
        if (signal?.aborted) return resolve(false);
        const timer = setTimeout(() => {
            signal?.removeEventListener('abort', onAbort);
            resolve(true);
        }, ms);
        const onAbort = () => {
            clearTimeout(timer);
            resolve(false);
        };
        signal?.addEventListener('abort', onAbort, { once: true });
    });

const server = http.createServer(async (req, res) => {
    const url = new URL(req.url || '/', `http://${req.headers.host || 'localhost'}`);

    if (url.pathname === '/healthz') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true }));
        return;
    }

    if (url.pathname.startsWith('/stats/')) {
        const id = url.pathname.slice('/stats/'.length);
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(stats.get(id) || { id, emittedTokens: 0, aborted: false }));
        return;
    }

    if (url.pathname === '/v1/chat/stream' || url.pathname === '/v1/ndjson/stream') {
        const isNdjson = url.pathname === '/v1/ndjson/stream';
        const tokens = Number(url.searchParams.get('tokens') || 40);
        const intervalMs = Number(url.searchParams.get('interval_ms') || 50);
        const respectAbort = url.searchParams.get('respect_abort') !== '0';
        const noTransform = url.searchParams.get('no_transform') === '1';
        const appGzipNoFlush = url.searchParams.get('app_gzip') === 'no_flush';
        const reqId = url.searchParams.get('id') || `req-${Date.now()}-${Math.random()}`;

        const ac = new AbortController();
        const record = { id: reqId, emittedTokens: 0, aborted: false, completed: false };
        stats.set(reqId, record);

        const markClosed = () => {
            if (!record.completed) {
                record.aborted = true;
                if (respectAbort) ac.abort();
            }
        };
        req.on('aborted', markClosed);
        res.on('close', markClosed);

        const headers = {
            'content-type': isNdjson
                ? 'application/x-ndjson; charset=utf-8'
                : 'text/event-stream; charset=utf-8',
            'cache-control': noTransform ? 'no-cache, no-transform' : 'no-cache',
            connection: 'keep-alive',
            ...(appGzipNoFlush ? { 'content-encoding': 'gzip' } : {}),
        };
        res.writeHead(200, headers);
        res.flushHeaders();

        let sink = res;
        if (appGzipNoFlush) {
            // Mirrors default Express compression() / FastAPI GZipMiddleware (zlib Z_NO_FLUSH 16KB window)
            const gz = zlib.createGzip({ flush: zlib.constants.Z_NO_FLUSH });
            gz.pipe(res);
            sink = gz;
        }

        for (let i = 1; i <= tokens; i++) {
            const ok = await sleep(intervalMs, respectAbort ? ac.signal : undefined);
            if (!ok && respectAbort) break;

            record.emittedTokens = i;
            const payload = JSON.stringify({
                id: reqId,
                seq: i,
                choices: [{ delta: { content: `token_${String(i).padStart(2, '0')} ` } }],
            });
            if (!res.writableEnded && !res.destroyed) {
                sink.write(isNdjson ? `${payload}\n` : `data: ${payload}\n\n`);
            }
        }

        if (!respectAbort || !ac.signal.aborted) {
            record.completed = true;
            if (!res.writableEnded && !res.destroyed) {
                sink.write(isNdjson ? '{"done":true}\n' : 'data: [DONE]\n\n');
                sink.end();
            }
        }
        return;
    }

    if (url.pathname === '/v1/agent/reasoning') {
        const pauseMs = Number(url.searchParams.get('pause_ms') || 16000);
        const heartbeatMs = Number(url.searchParams.get('heartbeat_ms') || 0);
        const ac = new AbortController();
        res.on('close', () => ac.abort());

        res.writeHead(200, {
            'content-type': 'text/event-stream; charset=utf-8',
            'cache-control': 'no-cache, no-transform',
            connection: 'keep-alive',
        });
        res.flushHeaders();

        // Initial acknowledgement token before long tool/reasoning pause
        await sleep(40, ac.signal);
        if (ac.signal.aborted) return;
        res.write('data: {"phase":"thinking_start","seq":1}\n\n');

        if (heartbeatMs > 0) {
            let remaining = pauseMs;
            while (remaining > 0 && !ac.signal.aborted) {
                const step = Math.min(heartbeatMs, remaining);
                const ok = await sleep(step, ac.signal);
                if (!ok) return;
                remaining -= step;
                if (remaining > 0 && !res.destroyed) {
                    res.write(': ping\n\n');
                }
            }
        } else {
            const ok = await sleep(pauseMs, ac.signal);
            if (!ok) return;
        }

        for (let i = 2; i <= 6; i++) {
            const ok = await sleep(40, ac.signal);
            if (!ok) return;
            res.write(`data: {"phase":"answer","seq":${i}}\n\n`);
        }
        res.write('data: [DONE]\n\n');
        res.end();
        return;
    }

    res.writeHead(404, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'not_found' }));
});

server.keepAliveTimeout = 65_000;
server.headersTimeout = 66_000;
server.requestTimeout = 0;

server.listen(PORT, '0.0.0.0', () => {
    console.log(`mock-llm-upstream listening on :${PORT}`);
});
