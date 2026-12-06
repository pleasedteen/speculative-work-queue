import { spawn, type ChildProcess } from 'node:child_process';
import { appendFileSync, existsSync, readFileSync } from 'node:fs';
import { dirname, isAbsolute, resolve } from 'node:path';
import { ApiError, QueueClient } from './client';
import { loadWorkerConfig } from './config';
import type { ClaimedReplica } from './types';

const config = loadWorkerConfig();
const client = new QueueClient(config.queueUrl);
const logPath = process.env.WORKER_LOG || '';
// Test hook: when WORKER_NO_SPAWN=1 the worker claims work but reports a
// failure without running anything. Used to finalize a case from a second
// worker deterministically.
const spawnCases = process.env.WORKER_NO_SPAWN !== '1';

const startedAt = Date.now();

type LogFields = Record<string, unknown>;

function log(event: string, fields: LogFields = {}): void {
  const line = JSON.stringify({ ts: Date.now(), workerId: config.workerId, event, ...fields });
  console.log(line);
  if (logPath) {
    try {
      appendFileSync(logPath, line + '\n');
    } catch (err) {
      console.error(`[worker] cannot append log: ${String(err)}`);
    }
  }
}

interface Manifest {
  [name: string]: string;
}

let manifest: Manifest = {};
let manifestDir = '';
try {
  manifest = JSON.parse(readFileSync(config.casesManifest, 'utf8')) as Manifest;
  manifestDir = dirname(config.casesManifest);
} catch (err) {
  log('manifest_error', { path: config.casesManifest, error: String(err) });
}

function resolveCaseScript(name: string): string | null {
  const entry = manifest[name];
  if (!entry) return null;
  const path = isAbsolute(entry) ? entry : resolve(manifestDir, entry);
  return existsSync(path) ? path : null;
}

interface CaseRun {
  exitCode: number | null;
  signal: NodeJS.Signals | null;
  stdout: string[];
  stderr: string[];
  durationMs: number;
  error?: string;
}

function runCase(replica: ClaimedReplica): Promise<CaseRun> {
  if (!spawnCases) {
    return Promise.resolve({
      exitCode: null,
      signal: null,
      stdout: [],
      stderr: [],
      durationMs: 0,
      error: 'case execution disabled (WORKER_NO_SPAWN=1)',
    });
  }
  const script = resolveCaseScript(replica.name);
  if (!script) {
    return Promise.resolve({
      exitCode: null,
      signal: null,
      stdout: [],
      stderr: [],
      durationMs: 0,
      error: `unknown case "${replica.name}" or script missing in manifest`,
    });
  }
  return new Promise((resolvePromise) => {
    const begin = Date.now();
    const stdout: string[] = [];
    const stderr: string[] = [];
    let child: ChildProcess;
    try {
      child = spawn(process.execPath, ['--no-warnings', script], {
        stdio: ['ignore', 'pipe', 'pipe'],
        env: {
          ...process.env,
          QUEUE_CASE_NAME: replica.name,
          QUEUE_CASE_ID: replica.caseId,
          QUEUE_REPLICA_ID: replica.replicaId,
          QUEUE_WORKER_ID: replica.workerId,
          QUEUE_ATTEMPT: String(replica.attempt),
          QUEUE_CASE_PARAMS: JSON.stringify(replica.params),
        },
      });
    } catch (err) {
      resolvePromise({
        exitCode: null,
        signal: null,
        stdout,
        stderr,
        durationMs: 0,
        error: String(err),
      });
      return;
    }
    log('case_start', { caseId: replica.caseId, replicaId: replica.replicaId, pid: child.pid ?? null, attempt: replica.attempt });
    child.stdout?.on('data', (chunk: Buffer) => {
      for (const line of chunk.toString('utf8').split('\n')) {
        if (line.trim()) stdout.push(line);
      }
    });
    child.stderr?.on('data', (chunk: Buffer) => {
      for (const line of chunk.toString('utf8').split('\n')) {
        if (line.trim()) stderr.push(line);
      }
    });
    child.on('error', (err) => {
      log('case_spawn_error', { caseId: replica.caseId, error: String(err) });
    });
    child.on('exit', (code, signal) => {
      const durationMs = Date.now() - begin;
      log('case_exit', {
        caseId: replica.caseId,
        replicaId: replica.replicaId,
        exitCode: code,
        signal,
        durationMs,
      });
      resolvePromise({ exitCode: code, signal, stdout, stderr, durationMs });
    });
  });
}

async function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/** Save with bounded retries for transient service outages. */
async function saveWithRetry(
  replica: ClaimedReplica,
  status: 'success' | 'failure',
  result: unknown,
  attempts = 6,
): Promise<unknown> {
  let lastErr: unknown;
  for (let i = 0; i < attempts; i++) {
    try {
      return await client.saveResult(replica.replicaId, status, result);
    } catch (err) {
      lastErr = err;
      if (isEligibilityError(err)) throw err;
      const transient =
        err instanceof ApiError &&
        (err.status === 0 || err.status === 502 || err.status === 503 || err.status === 504);
      if (!transient || i === attempts - 1) throw err;
      log('save_retry', {
        caseId: replica.caseId,
        replicaId: replica.replicaId,
        attempt: i + 1,
        error: String(err),
      });
      await sleep(Math.min(2000, 150 * 2 ** i));
    }
  }
  throw lastErr;
}

function isEligibilityError(err: unknown): boolean {
  return (
    err instanceof ApiError &&
    (err.status === 409 || err.status === 404) &&
    ['lease_expired', 'not_eligible', 'already_finalized', 'replica_not_found'].includes(err.code)
  );
}

let stopping = false;
let busy = false;
let currentlyRunning = false;
let ineligible = false;
let heartbeatTimer: NodeJS.Timeout | null = null;
let heartbeatInFlight = false;

function stopHeartbeat(): void {
  if (heartbeatTimer) {
    clearInterval(heartbeatTimer);
    heartbeatTimer = null;
  }
}

function startHeartbeat(replica: ClaimedReplica): void {
  if (config.heartbeatMs <= 0) return;
  heartbeatTimer = setInterval(async () => {
    if (heartbeatInFlight || !currentlyRunning) return;
    heartbeatInFlight = true;
    try {
      const beat = await client.heartbeat(replica.replicaId);
      log('heartbeat', {
        caseId: replica.caseId,
        replicaId: replica.replicaId,
        leaseExpiresAt: beat.leaseExpiresAt,
      });
    } catch (err) {
      if (isEligibilityError(err)) {
        markIneligible(replica, 'heartbeat', err);
      } else {
        log('heartbeat_error', {
          caseId: replica.caseId,
          replicaId: replica.replicaId,
          error: String(err),
        });
      }
    } finally {
      heartbeatInFlight = false;
    }
  }, config.heartbeatMs);
  heartbeatTimer.unref?.();
}

function markIneligible(replica: ClaimedReplica, source: string, err: unknown): void {
  if (ineligible) return;
  ineligible = true;
  const apiErr = err instanceof ApiError ? err : null;
  log('lease_lost', {
    caseId: replica.caseId,
    replicaId: replica.replicaId,
    source,
    code: apiErr?.code ?? null,
    message: apiErr?.message ?? String(err),
    // Explicit reminder of the contract: the child keeps running.
    stillRunning: currentlyRunning,
  });
}

async function mainLoop(): Promise<void> {
  log('worker_start', {
    queueUrl: config.queueUrl,
    leaseMs: config.leaseMs,
    heartbeatMs: config.heartbeatMs,
    casesManifest: config.casesManifest,
  });

  while (!stopping) {
    if (busy) {
      await sleep(50);
      continue;
    }

    let replica: ClaimedReplica | null = null;
    try {
      replica = await client.claim(config.workerId, config.leaseMs);
    } catch (err) {
      if (err instanceof ApiError && err.status === 400) {
        log('claim_rejected', { error: err.message });
        await sleep(config.pollMs);
        continue;
      }
      log('claim_error', { error: String(err) });
      await sleep(Math.max(config.pollMs, 150));
      continue;
    }

    if (!replica) {
      log('claim_probe', { result: 'empty' });
      await sleep(config.pollMs);
      continue;
    }
    if (stopping) {
      // Do not start a case after a stop request; leave the claim to expire.
      log('claim_discarded_on_stop', { caseId: replica.caseId, replicaId: replica.replicaId });
      break;
    }

    busy = true;
    currentlyRunning = true;
    ineligible = false;
    log('claim', {
      caseId: replica.caseId,
      replicaId: replica.replicaId,
      attempt: replica.attempt,
      leaseExpiresAt: replica.leaseExpiresAt,
      name: replica.name,
    });
    startHeartbeat(replica);

    // From here until the child's exit event, this worker is occupied. Even
    // when the lease is lost, we never jump to the next case early.
    const run = await runCase(replica);

    stopHeartbeat();
    currentlyRunning = false;

    if (run.error) {
      log('case_error', { caseId: replica.caseId, replicaId: replica.replicaId, error: run.error });
    }
    if (!ineligible) {
      try {
        const status: 'success' | 'failure' = run.exitCode === 0 ? 'success' : 'failure';
        const result = {
          workerId: config.workerId,
          replicaId: replica.replicaId,
          attempt: replica.attempt,
          exitCode: run.exitCode,
          signal: run.signal,
          durationMs: run.durationMs,
          stdout: run.stdout.slice(-50),
          stderr: run.stderr.slice(-50),
          error: run.error ?? null,
        };
        const saved = (await saveWithRetry(replica, status, result)) as {
          final?: { replicaId?: string; workerId?: string };
        };
        log('save_ok', {
          caseId: replica.caseId,
          replicaId: replica.replicaId,
          status,
          finalReplicaId: saved.final?.replicaId ?? null,
          finalWorkerId: saved.final?.workerId ?? null,
        });
      } catch (err) {
        if (isEligibilityError(err)) {
          markIneligible(replica, 'save', err);
        } else {
          log('save_error', {
            caseId: replica.caseId,
            replicaId: replica.replicaId,
            error: String(err),
          });
        }
      }
    } else {
      log('skip_save', {
        caseId: replica.caseId,
        replicaId: replica.replicaId,
        reason: 'replica lost submit eligibility during execution',
      });
    }

    busy = false;

    if (stopping) break;
  }

  log('worker_stop', { uptimeMs: Date.now() - startedAt });
}

process.on('SIGTERM', () => {
  if (!stopping) log('stop_requested', { busy });
  stopping = true;
  // The loop itself exits once the current child process has exited.
});
process.on('SIGINT', () => {
  if (!stopping) log('stop_requested', { busy });
  stopping = true;
});

mainLoop().catch((err) => {
  log('fatal', { error: err instanceof Error ? err.stack ?? err.message : String(err) });
  process.exit(1);
});
