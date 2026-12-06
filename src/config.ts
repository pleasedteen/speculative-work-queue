import { resolve } from 'node:path';

function intEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const value = Number(raw);
  if (!Number.isFinite(value) || !Number.isInteger(value) || value < 0) {
    throw new Error(`${name} must be a non-negative integer, got ${JSON.stringify(raw)}`);
  }
  return value;
}

export interface ServiceConfig {
  dbPath: string;
  host: string;
  port: number;
  rerunThresholdMs: number;
  defaultLeaseMs: number;
}

export function loadServiceConfig(): ServiceConfig {
  const rerunThresholdMs = intEnv('QUEUE_RERUN_THRESHOLD_MS', 5000);
  const defaultLeaseMs = intEnv('QUEUE_LEASE_MS', 30000);
  if (defaultLeaseMs <= 0) throw new Error('QUEUE_LEASE_MS must be positive');
  return {
    dbPath: resolve(process.env.QUEUE_DB ?? 'data/queue.sqlite'),
    host: process.env.QUEUE_HOST ?? '127.0.0.1',
    port: intEnv('QUEUE_PORT', 4780),
    rerunThresholdMs,
    defaultLeaseMs,
  };
}

export interface WorkerConfig {
  queueUrl: string;
  workerId: string;
  leaseMs: number;
  heartbeatMs: number;
  pollMs: number;
  casesManifest: string;
}

export function loadWorkerConfig(): WorkerConfig {
  const workerId = process.env.WORKER_ID ?? `worker-${process.pid}`;
  const heartbeatMs = intEnv('WORKER_HEARTBEAT_MS', 5000);
  const leaseMs = intEnv('WORKER_LEASE_MS', 30000);
  const pollMs = intEnv('WORKER_POLL_MS', 500);
  if (leaseMs <= 0) throw new Error('WORKER_LEASE_MS must be positive');
  return {
    queueUrl: (process.env.QUEUE_URL ?? 'http://127.0.0.1:4780').replace(/\/$/, ''),
    workerId,
    leaseMs,
    heartbeatMs,
    pollMs,
    casesManifest: resolve(
      process.env.WORKER_CASES_MANIFEST ??
        `${__dirname}/../../cases/manifest.json`,
    ),
  };
}
