import http from 'node:http';
import path from 'node:path';
import { Journal } from './store.mjs';
import { Engine } from './core.mjs';
import {
  PROTOCOL_VERSION,
  ProtocolError,
  normalizeComplete,
  normalizeEvents,
  normalizeJobSpec,
  normalizeRegister,
  safeEqual,
} from '../../../packages/protocol/src/index.mjs';

const MAX_BODY_BYTES = 4 * 1024 * 1024;

function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (chunk) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new ProtocolError('BODY_TOO_LARGE', 'request body exceeds 4MB', 413));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8');
      if (!raw.trim()) return resolve({});
      try {
        resolve(JSON.parse(raw));
      } catch {
        reject(new ProtocolError('INVALID_JSON', 'body must be valid JSON', 400));
      }
    });
    req.on('error', reject);
  });
}

function send(res, status, payload) {
  const body = JSON.stringify(payload, null, 2);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
    'cache-control': 'no-store',
  });
  res.end(body);
}

export function createCoordinatorServer({ engine, joinToken, logger = () => {} }) {
  const auth = (req) => {
    const header = req.headers.authorization || '';
    const token = header.startsWith('Bearer ') ? header.slice(7).trim() : '';
    if (!token) return null;
    if (safeEqual(token, joinToken)) return { kind: 'admin' };
    const worker = engine.authenticate(token);
    if (worker) return { kind: 'worker', worker };
    return null;
  };

  const requireAuth = (req, scopes) => {
    const identity = auth(req);
    if (!identity) throw new ProtocolError('UNAUTHORIZED', 'missing or invalid bearer token', 401);
    if (!scopes.includes(identity.kind)) {
      throw new ProtocolError('FORBIDDEN', `token scope ${identity.kind} cannot call this endpoint`, 403);
    }
    return identity;
  };

  const serveEvents = (req, res, jobId) => {
    const job = engine.getJob(jobId);
    const cursor = Number(new URL(req.url, 'http://localhost').searchParams.get('after') || 0);
    res.writeHead(200, {
      'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-cache, no-transform',
      connection: 'keep-alive',
      'x-accel-buffering': 'no',
    });
    res.write(`event: state\ndata: ${JSON.stringify({ job })}\n\n`);
    let after = Number.isFinite(cursor) ? cursor : 0;
    let closed = false;
    const flush = () => {
      if (closed) return;
      const events = engine.jobEvents(jobId, after);
      for (const event of events) {
        after = event.seq;
        res.write(`event: log\ndata: ${JSON.stringify(event)}\n\n`);
      }
      const current = engine.getJob(jobId);
      if (['succeeded', 'failed', 'canceled', 'dead'].includes(current.state) && events.length === 0) {
        res.write(`event: end\ndata: ${JSON.stringify({ state: current.state })}\n\n`);
        closed = true;
        clearInterval(timer);
        res.end();
      }
    };
    const timer = setInterval(() => {
      if (closed) return;
      flush();
      if (!closed) res.write(': ping\n\n');
    }, 700);
    req.on('close', () => {
      closed = true;
      clearInterval(timer);
    });
    flush();
  };

  const handler = async (req, res) => {
    const url = new URL(req.url, 'http://localhost');
    const segments = url.pathname.split('/').filter(Boolean);
    const method = req.method || 'GET';

    if (url.pathname === '/healthz') {
      return send(res, 200, { ok: true, protocolVersion: PROTOCOL_VERSION });
    }
    if (url.pathname === '/metrics') {
      requireAuth(req, ['admin']);
      const body = engine.metricsText();
      res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4; charset=utf-8' });
      return res.end(body);
    }
    if (url.pathname === '/v1/version') {
      return send(res, 200, { protocolVersion: PROTOCOL_VERSION, leaseTtlMs: engine.leaseTtlMs });
    }

    if (segments[0] !== 'v1') throw new ProtocolError('NOT_FOUND', 'unknown path', 404);

    if (segments[1] === 'workers') {
      if (method === 'POST' && segments[2] === 'register') {
        requireAuth(req, ['admin']);
        const body = normalizeRegister(await readBody(req));
        const registered = engine.registerWorker(body);
        logger(`worker registered: ${body.name} (${registered.workerId})`);
        return send(res, 201, registered);
      }
      if (method === 'POST' && segments[2] === 'heartbeat') {
        const identity = requireAuth(req, ['worker']);
        engine.heartbeat(identity.worker.id);
        return send(res, 200, { ok: true, serverTime: new Date().toISOString() });
      }
      if (method === 'POST' && segments[2] === 'lease') {
        const identity = requireAuth(req, ['worker']);
        const body = await readBody(req);
        const waitMs = Math.min(Math.max(Number(body.waitMs) || 0, 0), 60000);
        const lease = await engine.waitForJob(identity.worker.id, waitMs);
        if (!lease) {
          res.writeHead(204, { 'cache-control': 'no-store' });
          return res.end();
        }
        return send(res, 200, lease);
      }
      if (method === 'GET' && segments.length === 2) {
        requireAuth(req, ['admin', 'worker']);
        return send(res, 200, { workers: engine.listWorkers() });
      }
    }

    if (segments[1] === 'jobs') {
      if (method === 'POST' && segments.length === 2) {
        requireAuth(req, ['admin']);
        const spec = normalizeJobSpec(await readBody(req));
        const created = engine.createJob(spec);
        return send(res, created.deduplicated ? 200 : 201, created);
      }
      if (method === 'GET' && segments.length === 2) {
        requireAuth(req, ['admin', 'worker']);
        const jobs = engine.listJobs({ state: url.searchParams.get('state') || undefined, limit: Number(url.searchParams.get('limit')) || 50 });
        return send(res, 200, { jobs });
      }
      if (segments.length >= 3) {
        const jobId = segments[2];
        if (method === 'GET' && segments[3] === 'events') {
          requireAuth(req, ['admin', 'worker']);
          const after = Number(url.searchParams.get('after') || 0);
          return send(res, 200, { events: engine.jobEvents(jobId, Number.isFinite(after) ? after : 0) });
        }
        if (method === 'GET' && segments[3] === 'stream') {
          requireAuth(req, ['admin', 'worker']);
          return serveEvents(req, res, jobId);
        }
        if (method === 'GET' && segments.length === 3) {
          requireAuth(req, ['admin', 'worker']);
          return send(res, 200, { job: engine.getJob(jobId) });
        }
        if (method === 'POST' && segments[3] === 'renew') {
          requireAuth(req, ['worker']);
          const body = await readBody(req);
          const renewed = engine.renew(jobId, body.leaseId, Number(body.ttlMs) || undefined);
          return send(res, 200, renewed);
        }
        if (method === 'POST' && segments[3] === 'events') {
          requireAuth(req, ['worker']);
          const body = normalizeEvents(await readBody(req));
          const accepted = engine.appendEvents(jobId, body.leaseId, body.events);
          return send(res, 200, accepted);
        }
        if (method === 'POST' && segments[3] === 'complete') {
          requireAuth(req, ['worker']);
          const body = normalizeComplete(await readBody(req));
          const done = engine.complete(jobId, body);
          return send(res, 200, done);
        }
        if (method === 'POST' && segments[3] === 'cancel') {
          requireAuth(req, ['admin']);
          return send(res, 200, engine.cancel(jobId));
        }
      }
    }

    throw new ProtocolError('NOT_FOUND', 'unknown route', 404);
  };

  return http.createServer((req, res) => {
    Promise.resolve(handler(req, res)).catch((error) => {
      if (res.headersSent) {
        res.end();
        return;
      }
      if (error instanceof ProtocolError) {
        return send(res, error.status, { error: error.code, message: error.message });
      }
      logger(`unhandled error: ${error && error.stack ? error.stack : error}`);
      return send(res, 500, { error: 'INTERNAL', message: 'internal coordinator error' });
    });
  });
}

export async function startCoordinator(options = {}) {
  const {
    port = 0,
    host = '127.0.0.1',
    dataDir = path.resolve(process.cwd(), 'data'),
    joinToken = 'dev-join-token',
    leaseTtlMs = 60_000,
    workerTtlMs = 90_000,
    sweepIntervalMs = 1000,
    logger = () => {},
  } = options;

  const journal = new Journal(dataDir);
  const engine = Engine.boot({ journal, leaseTtlMs, workerTtlMs });
  engine.startSweeper(sweepIntervalMs);
  const server = createCoordinatorServer({ engine, joinToken, logger });

  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, resolve);
  });

  const address = server.address();
  const actualPort = typeof address === 'object' && address ? address.port : port;

  return {
    engine,
    server,
    journal,
    port: actualPort,
    url: `http://${host}:${actualPort}`,
    joinToken,
    async close() {
      engine.stop();
      await new Promise((resolve) => server.close(resolve));
      journal.close();
    },
  };
}
