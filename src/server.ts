import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { loadServiceConfig } from './config';
import { Queue, QueueError } from './queue';
import type { SubmitCaseInput } from './types';

const config = loadServiceConfig();
const queue = new Queue({
  dbPath: config.dbPath,
  rerunThresholdMs: config.rerunThresholdMs,
  defaultLeaseMs: config.defaultLeaseMs,
});

const MAX_BODY_BYTES = 1024 * 1024;

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  const data = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(data),
  });
  res.end(data);
}

function sendError(res: ServerResponse, err: unknown): void {
  if (err instanceof QueueError) {
    sendJson(res, err.status, {
      error: { code: err.code, message: err.message, details: err.details },
    });
    return;
  }
  const message = err instanceof Error ? err.message : String(err);
  console.error('[queue] unhandled error:', err);
  sendJson(res, 500, { error: { code: 'internal_error', message } });
}

async function readJsonBody(req: IncomingMessage): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let size = 0;
    req.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > MAX_BODY_BYTES) {
        reject(new QueueError(413, 'body_too_large', 'request body exceeds 1 MiB'));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on('error', reject);
    req.on('end', () => {
      if (chunks.length === 0) {
        reject(new QueueError(400, 'invalid_json', 'request body is required'));
        return;
      }
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch {
        reject(new QueueError(400, 'invalid_json', 'request body must be valid JSON'));
      }
    });
  });
}

function asObject(value: unknown): Record<string, unknown> {
  if (value === null || typeof value !== 'object' || Array.isArray(value)) {
    throw new QueueError(400, 'invalid_input', 'request body must be a JSON object');
  }
  return value as Record<string, unknown>;
}

function requireString(obj: Record<string, unknown>, key: string): string {
  const value = obj[key];
  if (typeof value !== 'string' || value === '') {
    throw new QueueError(400, 'invalid_input', `${key} must be a non-empty string`);
  }
  return value;
}

function optionalNumber(obj: Record<string, unknown>, key: string): number | undefined {
  const value = obj[key];
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new QueueError(400, 'invalid_input', `${key} must be a finite number`);
  }
  return value;
}

async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
  const method = req.method ?? 'GET';
  const url = new URL(req.url ?? '/', 'http://localhost');
  const path = url.pathname.replace(/\/+$/, '') || '/';

  if (method === 'GET' && path === '/health') {
    sendJson(res, 200, { ok: true, now: Date.now() });
    return;
  }
  if (method === 'GET' && path === '/config') {
    sendJson(res, 200, queue.configView());
    return;
  }
  if (method === 'GET' && path === '/stats') {
    sendJson(res, 200, queue.stats());
    return;
  }
  if (method === 'GET' && path === '/cases') {
    sendJson(res, 200, { cases: queue.listCases() });
    return;
  }
  if (method === 'POST' && path === '/cases') {
    const body = asObject(await readJsonBody(req));
    const input: SubmitCaseInput = {
      caseId: body.caseId as string | undefined,
      name: body.name as string,
      params: body.params as Record<string, unknown> | undefined,
    };
    sendJson(res, 201, queue.submitCase(input));
    return;
  }
  const caseMatch = path.match(/^\/cases\/([^/]+)$/);
  if (caseMatch) {
    const caseId = decodeURIComponent(caseMatch[1]);
    if (method === 'GET') {
      sendJson(res, 200, queue.getCase(caseId));
      return;
    }
    throw new QueueError(405, 'method_not_allowed', `${method} not allowed on /cases/:id`);
  }
  if (method === 'POST' && path === '/claim') {
    const body = asObject(await readJsonBody(req));
    const workerId = requireString(body, 'workerId');
    const leaseMs = optionalNumber(body, 'leaseMs');
    const replica = queue.claim(workerId, leaseMs);
    sendJson(res, 200, { replica });
    return;
  }
  if (method === 'POST' && path === '/heartbeat') {
    const body = asObject(await readJsonBody(req));
    const replicaId = requireString(body, 'replicaId');
    sendJson(res, 200, queue.heartbeat(replicaId));
    return;
  }
  if (method === 'POST' && path === '/results') {
    const body = asObject(await readJsonBody(req));
    const replicaId = requireString(body, 'replicaId');
    const status = requireString(body, 'status');
    if (status !== 'success' && status !== 'failure') {
      throw new QueueError(400, 'invalid_input', 'status must be "success" or "failure"');
    }
    const final = queue.saveResult(replicaId, status, body.result);
    sendJson(res, 201, { saved: true, final });
    return;
  }

  throw new QueueError(404, 'not_found', `no route for ${method} ${path}`);
}

const server: Server = createServer((req, res) => {
  handle(req, res).catch((err) => sendError(res, err));
});

server.listen(config.port, config.host, () => {
  console.log(`[queue] listening on http://${config.host}:${config.port}`);
  console.log(`[queue] db=${config.dbPath}`);
  console.log(
    `[queue] rerunThresholdMs=${config.rerunThresholdMs} defaultLeaseMs=${config.defaultLeaseMs}`,
  );
});

let shuttingDown = false;
function shutdown(signal: string): void {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`[queue] ${signal} received, shutting down`);
  server.closeAllConnections?.();
  server.close(() => {
    queue.close();
    console.log('[queue] closed');
    process.exit(0);
  });
  setTimeout(() => {
    try {
      queue.close();
    } catch {
      // ignore
    }
    process.exit(0);
  }, 2000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));
