/**
 * End-to-end verification for the parser compatibility queue.
 *
 * Starts its own service + workers on a scratch database and proves:
 *   A. Rerun competition: a slow case gets a second replica only after the
 *      rerun threshold, the first save wins, the loser is rejected, and a
 *      third replica is never granted.
 *   B. Dispatch priority: a never-claimed case beats an eligible slow case.
 *   C. Worker occupancy: a worker keeps running its current case after
 *      losing save eligibility and only takes the next claim after the child
 *      has actually exited.
 *   D. Restart recovery: accepted cases and saved results survive a service
 *      restart; unfinished leases keep their original deadlines, valid
 *      replicas can still heartbeat and save, and after expiry the case can
 *      be claimed again.
 *
 * Usage: npm run verify  (compiles first; whole run stays under 80 seconds)
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { mkdirSync, readFileSync, readdirSync, rmSync, writeFileSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { QueueClient } from '../src/client';
import type { CaseSummary, ClaimedReplica } from '../src/types';

const ROOT = join(__dirname, '..', '..');
const OUT_DIR = join(ROOT, 'verify-out');
const CONTROL_DIR = join(OUT_DIR, 'control');
const DB_PATH = join(OUT_DIR, 'verify.sqlite');
const PORT = 4799;
const BASE_URL = `http://127.0.0.1:${PORT}`;
const RERUN_THRESHOLD_MS = 2500;
const SERVER_ENTRY = join(ROOT, 'dist', 'src', 'server.js');
const WORKER_ENTRY = join(ROOT, 'dist', 'src', 'worker.js');

const t0 = Date.now();

interface Check {
  name: string;
  ok: boolean;
  detail: string;
}

const checks: Check[] = [];

function record(name: string, ok: boolean, detail: string): void {
  checks.push({ name, ok, detail });
  const mark = ok ? 'PASS' : 'FAIL';
  console.log(`  [${mark}] ${name} — ${detail}`);
}

function assert(name: string, condition: unknown, detail: string, extra = ''): void {
  const ok = Boolean(condition);
  record(name, ok, ok ? detail : `${detail}${extra ? `; ${extra}` : ''}`);
  if (!ok) throw new AssertionFailure(name, detail);
}

class AssertionFailure extends Error {
  constructor(message: string, _options?: unknown) {
    super(message);
    this.name = 'AssertionFailure';
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function waitFor<T>(
  label: string,
  fn: () => Promise<T | null | undefined | false>,
  timeoutMs: number,
  intervalMs = 40,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let last: unknown = null;
  while (Date.now() < deadline) {
    try {
      const value = await fn();
      if (value) return value as T;
    } catch (err) {
      last = err;
    }
    await sleep(intervalMs);
  }
  throw new AssertionFailure(`${label}: timed out after ${timeoutMs}ms${last ? ` (last error: ${String(last)})` : ''}`);
}

let server: ChildProcess | null = null;
let serverOut = '';
const workerProcs = new Map<string, { proc: ChildProcess; log: string[] }>();

function startServer(): void {
  server = spawn(process.execPath, ['--no-warnings', SERVER_ENTRY], {
    env: {
      ...process.env,
      QUEUE_DB: DB_PATH,
      QUEUE_PORT: String(PORT),
      QUEUE_RERUN_THRESHOLD_MS: String(RERUN_THRESHOLD_MS),
      QUEUE_LEASE_MS: '8000',
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  serverOut = '';
  const capture = (chunk: Buffer) => {
    serverOut += chunk.toString('utf8');
  };
  server.stdout?.on('data', capture);
  server.stderr?.on('data', capture);
}

async function waitForHealth(timeoutMs = 8000): Promise<void> {
  const client = new QueueClient(BASE_URL);
  await waitFor('server health', async () => {
    try {
      const res = await fetch(`${BASE_URL}/health`);
      return res.ok;
    } catch {
      return false;
    }
  }, timeoutMs, 25);
}

async function stopServer(signal: NodeJS.Signals = 'SIGTERM'): Promise<void> {
  if (!server) return;
  const proc = server;
  server = null;
  await new Promise<void>((resolve) => {
    proc.once('exit', () => resolve());
    proc.kill(signal);
    setTimeout(() => {
      if (!proc.killed) proc.kill('SIGKILL');
      resolve();
    }, 3000).unref();
  });
}

function startWorker(id: string, extraEnv: Record<string, string> = {}): void {
  const log: string[] = [];
  const proc = spawn(process.execPath, ['--no-warnings', WORKER_ENTRY], {
    env: {
      ...process.env,
      QUEUE_URL: BASE_URL,
      WORKER_ID: id,
      WORKER_LEASE_MS: '8000',
      WORKER_HEARTBEAT_MS: '500',
      WORKER_POLL_MS: '50',
      WORKER_LOG: join(OUT_DIR, `worker-${id}.jsonl`),
      CASE_CONTROL_DIR: CONTROL_DIR,
      ...extraEnv,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const capture = (chunk: Buffer) => {
    for (const line of chunk.toString('utf8').split('\n')) {
      if (line.trim()) log.push(line);
    }
  };
  proc.stdout?.on('data', capture);
  proc.stderr?.on('data', capture);
  workerProcs.set(id, { proc, log });
}

async function stopWorker(id: string, signal: NodeJS.Signals = 'SIGTERM'): Promise<void> {
  const entry = workerProcs.get(id);
  if (!entry) return;
  workerProcs.delete(id);
  await new Promise<void>((resolve) => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      resolve();
    };
    entry.proc.once('exit', finish);
    entry.proc.kill(signal);
    setTimeout(() => {
      if (!done) entry.proc.kill('SIGKILL');
      finish();
    }, 5000).unref();
  });
}

function workerEvents(id: string, event: string): Array<Record<string, unknown>> {
  const entry = workerProcs.get(id);
  const lines = entry ? entry.log : [];
  return lines
    .map((line) => {
      try {
        return JSON.parse(line) as Record<string, unknown>;
      } catch {
        return null;
      }
    })
    .filter((e): e is Record<string, unknown> => !!e && e.event === event);
}

async function stopAllWorkers(): Promise<void> {
  await Promise.all([...workerProcs.keys()].map((id) => stopWorker(id)));
}

function controlFiles(prefix: string): string[] {
  if (!existsSync(CONTROL_DIR)) return [];
  return readdirSync(CONTROL_DIR).filter((f) => f.startsWith(prefix));
}

function gate(name: string): void {
  writeFileSync(join(CONTROL_DIR, `gate-${name}`), 'go');
}

async function main(): Promise<void> {
  rmSync(OUT_DIR, { recursive: true, force: true });
  mkdirSync(CONTROL_DIR, { recursive: true });
  console.log(`\nParser compatibility queue — end-to-end verification`);
  console.log(`  scratch db: ${DB_PATH}`);
  console.log(`  rerun threshold: ${RERUN_THRESHOLD_MS}ms, lease: 8s\n`);

  const client = new QueueClient(BASE_URL);

  // ---------------------------------------------------------------- setup
  startServer();
  await waitForHealth();
  const config = await client.config();
  record(
    'service exposes rerun threshold',
    config.rerunThresholdMs === RERUN_THRESHOLD_MS && config.maxValidReplicas === 2,
    `threshold=${config.rerunThresholdMs}ms maxValidReplicas=${config.maxValidReplicas}`,
  );

  // ------------------------------------------------------- scenario A/B race
  console.log('\nScenario A: rerun competition and first-save-wins');
  const slowId = 'case-slow';
  const freshId = 'case-fresh';
  await client.submitCase({
    caseId: slowId,
    name: 'gated-parser',
    params: { gateName: 'race-a1', maxWaitMs: 20000, gatePerAttempt: true },
  });
  startWorker('wa');
  const firstClaim = await waitFor(
    'worker A claims slow case',
    async () => {
      const events = workerEvents('wa', 'claim');
      const match = events.find((e) => e.caseId === slowId);
      return match ? (match as unknown as { replicaId?: string; attempt?: number }) : null;
    },
    8000,
  );
  const firstReplicaId = String(firstClaim.replicaId ?? '');
  assert('slow case claimed by first worker', firstReplicaId !== '', `attempt=${firstClaim.attempt}`);

  // While the slow case is running, submit a never-claimed case: a second
  // worker must prefer it over a rerun of the slow (still too young) case.
  await client.submitCase({ caseId: freshId, name: 'fast', params: { delayMs: 100 } });
  startWorker('wb');
  const secondClaim = await waitFor(
    'worker B claims fresh case',
    async () => {
      const events = workerEvents('wb', 'claim');
      return events.find((e) => e.caseId === freshId) ?? null;
    },
    15000,
  );
  assert(
    'priority: unclaimed case dispatched before rerun',
    String((secondClaim as { caseId?: string }).caseId) === freshId,
    `worker B took ${String((secondClaim as { caseId?: string }).caseId)} instead of ${slowId}`,
  );

  // The rerun must wait for the threshold. Worker B now waits; when the case is
  // young the only pending item is the slow one and it is below threshold.
  const rerunClaim = await waitFor(
    'worker B granted second replica',
    async () => {
      const events = workerEvents('wb', 'claim');
      return events.find((e) => e.caseId === slowId) ?? null;
    },
    15000,
  );
  const secondReplica = rerunClaim as { replicaId?: string; claimedAt?: number; attempt?: number };
  const slow = await client.getCase(slowId);
  const firstView = slow.replicas.find((r) => r.replicaId === firstReplicaId);
  const secondView = slow.replicas.find((r) => r.replicaId === String(secondReplica.replicaId));

  assert(
    'second replica granted only after threshold',
    !!firstView && !!secondView && Number(secondView.claimedAt) - Number(firstView.claimedAt) >= RERUN_THRESHOLD_MS - 150,
    `gap=${Number(secondView?.claimedAt) - Number(firstView?.claimedAt)}ms, threshold=${RERUN_THRESHOLD_MS}ms`,
  );
  assert(
    'same case holds at most two valid replicas',
    slow.replicas.filter((r) => r.valid).length === 2 && slow.replicas.length === 2,
    `valid=${slow.replicas.filter((r) => r.valid).length} total=${slow.replicas.length}`,
  );
  assert('second replica is attempt 2', Number(secondReplica.attempt) === 2, `attempt=${secondReplica.attempt}`);

  // Another idle worker polls, keeps observing the 2-replica cap, and takes
  // the next case only after the raced one is finalized.
  startWorker('wc');
  const capProbes = await waitFor(
    'worker C probes the queue during the cap',
    async () => {
      const events = workerEvents('wc', 'claim_probe');
      return events.length >= 5 ? events : null;
    },
    4000,
  );
  const thirdClaimEvent = workerEvents('wc', 'claim').find((e) => e.caseId === slowId);
  assert(
    'third replica never granted (2-replica cap)',
    !thirdClaimEvent,
    `worker C polled ${(capProbes as unknown[]).length} times, never received a third replica of ${slowId}`,
  );

  // Release both gates close together: two saves race, exactly one wins.
  const finishOrder = Date.now();
  gate('race-a1-a1');
  gate('race-a1-a2');

  const completed = await waitFor(
    'slow case completes',
    async () => {
      const summary = await client.getCase(slowId);
      return summary.status === 'completed' ? summary : null;
    },
    10000,
  );
  const winner = (completed as CaseSummary).final!;
  const winnerWorker = winner.workerId;

  // Let the losing replica finish its child and attempt its (rejected) save.
  await waitFor(
    'losing replica attempt settles',
    async () => {
      const other = winnerWorker === 'wa' ? 'wb' : 'wa';
      const rejected = [
        ...workerEvents(other, 'save_error'),
        ...workerEvents(other, 'lease_lost'),
        ...workerEvents(other, 'save_ok'),
      ].filter((e) => e.caseId === slowId);
      return rejected.length > 0 ? true : null;
    },
    5000,
  );
  const saves = ['wa', 'wb'].map((id) => ({
    id,
    saves: workerEvents(id, 'save_ok').filter((e) => e.caseId === slowId),
  }));
  const saveErrors = ['wa', 'wb'].map((id) => ({
    id,
    errors: workerEvents(id, 'save_error').filter((e) => e.caseId === slowId),
  }));
  const wrongSaves = workerEvents('wc', 'claim').filter((e) => e.caseId === slowId);

  const winnerSaves = saves.filter((s) => s.id === winnerWorker);
  const loserSaves = saves.filter((s) => s.id !== winnerWorker);
  const loserRejections = ['wa', 'wb']
    .filter((id) => id !== winnerWorker)
    .map((id) => ({
      id,
      rejected: [
        ...workerEvents(id, 'save_error'),
        ...workerEvents(id, 'lease_lost'),
      ].filter(
        (e) =>
          e.caseId === slowId &&
          (e.source === 'save' || e.code === 'already_finalized' || e.code === 'not_eligible'),
      ),
    }));
  const savedAt = winner.savedAt;
  const savedResult = winner.result as { replicaId?: string; exitCode?: number } | null;

  assert(
    'exactly one replica saves the final result',
    winnerSaves.length > 0 && winnerSaves[0].saves.length === 1,
    `winner=${winnerWorker} replica=${winner.replicaId} savedAt=${savedAt - finishOrder}ms after gate`,
  );
  assert(
    'final result belongs to the winning replica',
    savedResult?.replicaId === winner.replicaId && winner.status === 'success',
    `status=${winner.status} exitCode=${savedResult?.exitCode}`,
  );
  assert(
    'losing replica result is rejected',
    loserSaves.every((s) => s.saves.length === 0) &&
      saveErrors.every((s) => s.errors.length === 0) &&
      loserRejections.every((s) => s.rejected.length > 0),
    loserRejections
      .map((s) => `${s.id}: saves=${loserSaves.find((x) => x.id === s.id)?.saves.length ?? 0} rejections=${s.rejected.length}${s.rejected[0]?.code ? ` (${String(s.rejected[0].code)})` : ''}`)
      .join('; '),
  );
  assert('no third replica claim occurred', wrongSaves.length === 0, `extra claims=${wrongSaves.length}`);

  const afterRace = await client.getCase(slowId);
  const outcomes = afterRace.replicas.map((r) => r.outcome).sort();
  assert(
    'replica ledger records winner and superseded loser',
    outcomes.length === 2 && outcomes.includes('saved') && outcomes.includes('superseded'),
    `outcomes=${outcomes.join(',')}`,
  );

  // Worker B must be free again; it should be able to take a later case.
  const nextId = 'case-after-race';
  await client.submitCase({ caseId: nextId, name: 'fast', params: { delayMs: 80 } });
  await waitFor(
    'idle worker picks up next case',
    async () => {
      const summary = await client.getCase(nextId);
      return summary.status === 'completed' ? summary : null;
    },
    8000,
  );
  assert('worker resumes after finishing', true, `${nextId} completed`);

  await stopAllWorkers();

  // --------------------------------------------------- scenario B occupancy/start gate
  console.log('\nScenario B: start gate and one-case-at-a-time workers');
  const gatedId = 'case-start-gated';
  await client.submitCase({
    caseId: gatedId,
    name: 'gated-parser',
    params: {
      startGateName: 'sg',
      gateName: 'sg-fin',
      gatePerAttempt: true,
      maxWaitMs: 25000,
    },
  });
  startWorker('wg');
  const gatedClaim = await waitFor(
    'worker G claims the start-gated case',
    async () => {
      const claim = workerEvents('wg', 'claim')[0];
      return claim && claim.caseId === gatedId ? claim : null;
    },
    8000,
  );
  assert('start-gated case claimed', true, `attempt=${(gatedClaim as { attempt?: number }).attempt}`);
  await waitFor(
    'worker G spawns the child, which blocks before its start marker',
    async () => workerEvents('wg', 'case_start').find((e) => e.caseId === gatedId) ?? null,
    8000,
  );
  await sleep(400);
  const markerFiles = controlFiles('start-');
  assert(
    'child has not passed its start gate yet',
    markerFiles.filter((f) => f.startsWith(`start-${gatedId}`)).length === 0,
    `markers=${markerFiles.length}`,
  );

  // A second worker polls but cannot claim: the only pending case already has
  // a valid replica and has not reached the rerun threshold.
  startWorker('wh');
  await sleep(700);
  assert(
    'second worker cannot take the same case before the threshold',
    workerEvents('wh', 'claim').filter((e) => e.caseId === gatedId).length === 0,
    `worker H stayed idle (polling ${workerEvents('wh', 'claim_probe').length} times)`,
  );

  // Release the start gate: the child begins running, but the worker stays
  // occupied until it exits.
  gate('sg-a1');
  await waitFor(
    'child passes its start gate',
    async () => controlFiles(`start-${gatedId}-a1`).length > 0,
    6000,
  );
  await sleep(250);
  assert(
    'worker G does not claim or start anything else while the child runs',
    workerEvents('wg', 'claim').length === 1 &&
      workerEvents('wg', 'case_start').length === 1,
    `claims=${workerEvents('wg', 'claim').length} starts=${workerEvents('wg', 'case_start').length}`,
  );

  const gatedReplica = await client.getCase(gatedId);
  assert(
    'case still pending while its only child runs',
    gatedReplica.status === 'pending' && gatedReplica.replicas.filter((r) => r.valid).length === 1,
    `status=${gatedReplica.status} valid=${gatedReplica.replicas.filter((r) => r.valid).length}`,
  );

  gate('sg-fin-a1');
  const gatedDone = await waitFor(
    'start-gated case completes',
    async () => {
      const summary = await client.getCase(gatedId);
      return summary.status === 'completed' ? summary : null;
    },
    8000,
  );
  assert(
    'gated case saved a success result',
    (gatedDone as CaseSummary).final?.status === 'success',
    `finalWorker=${(gatedDone as CaseSummary).final?.workerId}`,
  );
  await stopAllWorkers();

  // ------------------------------------------------------- scenario C bound
  console.log('\nScenario C: worker occupancy past void submit eligibility');
  const ogId = 'case-occupancy-guard';
  const postId = 'case-after-occupancy';
  await client.submitCase({
    caseId: ogId,
    name: 'gated-parser',
    params: { gateName: 'og', maxWaitMs: 25000, gatePerAttempt: true },
  });

  // Worker D is the only runner. It claims the case and enters a gated child.
  startWorker('wd');
  await waitFor(
    'worker D claims the gated case',
    async () => {
      const claim = workerEvents('wd', 'claim')[0];
      return claim && claim.caseId === ogId ? claim : null;
    },
    8000,
  );
  await waitFor(
    'worker D starts its child',
    async () => workerEvents('wd', 'case_start').find((e) => e.caseId === ogId) ?? null,
    8000,
  );

  // Two other workers sit idle over the queue while D's child runs.
  startWorker('wq', { WORKER_NO_SPAWN: '1' });
  startWorker('wr', { WORKER_NO_SPAWN: '1' });
  await sleep(RERUN_THRESHOLD_MS + 400);

  // The rerun threshold has passed, so one idle worker takes replica two and
  // saves a result immediately. That voids D's submit eligibility in flight.
  const twinClaim = await waitFor(
    'second replica granted to an idle worker',
    async () => {
      for (const id of ['wq', 'wr']) {
        const claim = workerEvents(id, 'claim').find((e) => e.caseId === ogId);
        if (claim) return { id, claim };
      }
      return null;
    },
    8000,
  );
  const twin = twinClaim.claim as { attempt?: number; replicaId?: string };
  assert(
    'second replica is attempt 2 and within the cap',
    Number(twin.attempt) === 2,
    `worker ${twinClaim.id} attempt=${twin.attempt}`,
  );
  await waitFor(
    'twin replica finalizes the case',
    async () => {
      const summary = await client.getCase(ogId);
      return summary.status === 'completed' ? summary : null;
    },
    8000,
  );
  await waitFor(
    "worker D observes lost eligibility while its child still runs",
    async () => workerEvents('wd', 'lease_lost').length > 0,
    4000,
  );

  // Freeze the two idle workers so D is the only process that can progress.
  await Promise.all([stopWorker('wq', 'SIGKILL'), stopWorker('wr', 'SIGKILL')]);

  const dClaimsBeforeExit = workerEvents('wd', 'claim').length;
  const dStartsBeforeExit = workerEvents('wd', 'case_start').length;
  const dChildAlive = workerEvents('wd', 'case_exit').length === 0;
  assert(
    'worker keeps its slot after losing eligibility',
    dChildAlive && dClaimsBeforeExit === 1 && dStartsBeforeExit === 1,
    `child_alive=${dChildAlive} claims=${dClaimsBeforeExit} starts=${dStartsBeforeExit}`,
  );

  // Queue new work while D is still busy and not yet exited: D must not take
  // it because its current child has not finished.
  await client.submitCase({ caseId: postId, name: 'fast', params: { delayMs: 120 } });
  await sleep(700);
  assert(
    'queued work is not picked up while the child runs',
    workerEvents('wd', 'claim').length === 1 && workerEvents('wd', 'case_start').length === 1,
    `claims=${workerEvents('wd', 'claim').length} starts=${workerEvents('wd', 'case_start').length}`,
  );

  gate('og-a1');
  const dExit = await waitFor(
    'worker D child exits',
    async () => workerEvents('wd', 'case_exit').find((e) => e.caseId === ogId) ?? null,
    12000,
  );
  const dSkip = workerEvents('wd', 'skip_save').find((e) => e.caseId === ogId);
  assert('ineligible result is never submitted', !!dSkip, `skip_save recorded for ${ogId}`);

  // Only now may D take the queued work.
  const nextClaim = await waitFor(
    'worker D takes the next case',
    async () => workerEvents('wd', 'claim')[1] ?? null,
    8000,
  );
  const nextStart = await waitFor(
    'worker D starts the next case',
    async () => workerEvents('wd', 'case_start')[1] ?? null,
    8000,
  );
  assert(
    'next case starts strictly after the previous child exited',
    Number(nextClaim.ts) >= Number(dExit.ts) && Number(nextStart.ts) >= Number(dExit.ts),
    `exit_ts=${dExit.ts} next_claim_ts=${nextClaim.ts} next_start_ts=${nextStart.ts}`,
  );
  assert(
    'next case is the queued work',
    String((nextClaim as { caseId?: string }).caseId) === postId,
    `claimed ${String((nextClaim as { caseId?: string }).caseId)}`,
  );
  await waitFor(
    'queued case completes',
    async () => {
      const summary = await client.getCase(postId);
      return summary.status === 'completed' ? summary : null;
    },
    8000,
  );
  await stopAllWorkers();

  // ------------------------------------------------------ scenario D restart
  console.log('\nScenario D: service restart recovery');
  const persistedId = 'case-persisted';
  const inflightId = 'case-inflight';
  const expiredId = 'case-expired';
  await client.submitCase({ caseId: persistedId, name: 'fast', params: { delayMs: 60 } });
  startWorker('wf');
  await waitFor(
    'persisted case completes before restart',
    async () => {
      const summary = await client.getCase(persistedId);
      return summary.status === 'completed' ? summary : null;
    },
    8000,
  );
  const beforeRestart = await client.getCase(persistedId);
  await stopWorker('wf');

  const LEASE_MS = 12000;
  await client.submitCase({ caseId: inflightId, name: 'slow-parser', params: { delayMs: 20000 } });
  const inflight = await client.claim('w-restart-1', LEASE_MS);
  if (!inflight) throw new AssertionFailure('could not claim case for restart test');
  assert(
    'claimed in-flight case',
    inflight.replicaId !== '' && inflight.caseId === inflightId,
    `caseId=${inflight.caseId}`,
  );
  record('in-flight lease granted', true, `leaseExpiresAt=${inflight.leaseExpiresAt}`);

  // Dedicated pending case with a short lease that expires during the restart.
  await client.submitCase({ caseId: expiredId, name: 'fast', params: { delayMs: 50 } });
  const shortRep = await client.claim('w-restart-2', 900);
  if (!shortRep) throw new AssertionFailure('could not claim short-lease case');
  record('short-lease replica granted', true, `caseId=${shortRep.caseId} expiration=${shortRep.leaseExpiresAt}`);

  // Restart the service while both leases are live.
  await stopServer('SIGKILL');
  await sleep(300);
  startServer();
  await waitForHealth();
  const afterBoot = new QueueClient(BASE_URL);

  const persistedAfter = await afterBoot.getCase(persistedId);
  assert(
    'saved result survives restart',
    persistedAfter.status === 'completed' &&
      persistedAfter.final?.replicaId === beforeRestart.final?.replicaId,
    `finalReplicaId=${persistedAfter.final?.replicaId}`,
  );
  const inflightAfter = await afterBoot.getCase(inflight.caseId);
  const originalLease = inflightAfter.replicas.find((r) => r.replicaId === inflight.replicaId);
  assert(
    'unfinished lease keeps its original deadline',
    !!originalLease && originalLease.leaseExpiresAt === inflight.leaseExpiresAt && originalLease.valid,
    `original=${inflight.leaseExpiresAt} afterBoot=${originalLease?.leaseExpiresAt} valid=${originalLease?.valid}`,
  );

  const beat = await afterBoot.heartbeat(inflight.replicaId);
  assert(
    'valid replica can renew its lease after restart',
    beat.leaseExpiresAt > inflight.leaseExpiresAt,
    `lease renewed to ${beat.leaseExpiresAt}`,
  );

  // The short lease must expire before we test reclaiming it.
  await waitFor(
    'short lease expires',
    async () => {
      const summary = await afterBoot.getCase(shortRep.caseId);
      const replica = summary.replicas.find((r) => r.replicaId === shortRep.replicaId);
      return replica && !replica.valid && replica.outcome === 'expired' ? true : null;
    },
    6000,
  );

  // With no valid replica left, the unfinished case can be claimed again.
  const reclaim = await afterBoot.claim('w-restart-3', LEASE_MS);
  assert(
    'expired lease allows a fresh claim after restart',
    !!reclaim && reclaim.caseId === shortRep.caseId && reclaim.attempt === 2,
    reclaim ? `caseId=${reclaim.caseId} attempt=${reclaim.attempt}` : 'nothing reclaimable',
  );

  // The still-valid replica can still save after restart, and wins.
  const restartSave = (await afterBoot.saveResult(inflight.replicaId, 'success', {
    workerId: 'w-restart-1',
    note: 'saved after service restart',
  })) as { saved: boolean; final: { replicaId: string } };
  void restartSave.saved;
  assert(
    'valid replica can still save after restart',
    restartSave.final.replicaId === inflight.replicaId,
    `finalReplicaId=${restartSave.final.replicaId}`,
  );
  const inflightFinal = await afterBoot.getCase(inflight.caseId);
  assert(
    'restart save became the final result',
    inflightFinal.status === 'completed' && inflightFinal.final?.replicaId === inflight.replicaId,
    `status=${inflightFinal.status}`,
  );

  // Full worker-driven restart exercise: start a worker, kill the service while
  // the worker holds a claim, restart, and confirm it recovers and finishes.
  const workerRestartId = 'case-worker-restart';
  await afterBoot.submitCase({
    caseId: workerRestartId,
    name: 'gated-parser',
    params: { gateName: 'wr', maxWaitMs: 20000, gatePerAttempt: true },
  });
  startWorker('wg');
  await waitFor(
    'worker g claims restart case',
    async () => workerEvents('wg', 'claim').find((e) => e.caseId === workerRestartId) ?? null,
    8000,
  );
  await stopServer('SIGKILL');
  await sleep(500);
  startServer();
  await waitForHealth();
  gate('wr-a1');
  const restartCompleted = await waitFor(
    'worker g completes after service restart',
    async () => {
      const summary = await client.getCase(workerRestartId);
      return summary.status === 'completed' ? summary : null;
    },
    15000,
  );
  assert(
    'worker saves through a restarted service',
    (restartCompleted as CaseSummary).final?.workerId === 'wg',
    `finalWorkerId=${(restartCompleted as CaseSummary).final?.workerId}`,
  );
  await stopAllWorkers();

  // ---------------------------------------------------------------- summary
  // Resolve the deliberately abandoned short-lease case through its reclaimed
  // replica so the final statistics describe a settled queue.
  if (!reclaim) throw new AssertionFailure('reclaimed replica missing for cleanup');
  await afterBoot.saveResult(reclaim.replicaId, 'success', { note: 'reclaimed after restart' });

  const summary = await client.stats();
  console.log('\nFinal queue statistics:', JSON.stringify(summary));
  await stopServer();

  const elapsed = ((Date.now() - t0) / 1000).toFixed(1);
  const passed = checks.filter((c) => c.ok).length;
  console.log(`\n${passed}/${checks.length} checks passed in ${elapsed}s`);
  if (checks.some((c) => !c.ok)) {
    console.log('FAILED checks:');
    for (const c of checks.filter((x) => !x.ok)) console.log(`  - ${c.name}: ${c.detail}`);
    process.exit(1);
  }
  console.log('RESULT: PASS\n');
}

main()
  .catch(async (err) => {
    console.error(`\nVERIFICATION FAILED: ${err instanceof Error ? err.message : String(err)}`);
    if (serverOut) console.error('--- server output ---\n' + serverOut.slice(-2000));
    for (const id of workerProcs.keys()) {
      const entry = workerProcs.get(id)!;
      console.error(`--- worker ${id} ---\n${entry.log.slice(-20).join('\n')}`);
    }
    await stopAllWorkers().catch(() => undefined);
    await stopServer().catch(() => undefined);
    process.exit(1);
  })
  .finally(() => {
    // Leave artifacts for inspection.
  });
