import { randomUUID } from 'node:crypto';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import type {
  CaseListEntry,
  CaseSummary,
  ClaimedReplica,
  FinalResult,
  HeartbeatResult,
  QueueConfigView,
  QueueStats,
  ReplicaView,
  SubmitCaseInput,
} from './types';

/** The spec fixes this at two concurrent valid replicas per case. */
export const MAX_VALID_REPLICAS = 2;

export class QueueError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
    public readonly details?: unknown,
  ) {
    super(message);
    this.name = 'QueueError';
  }
}

export interface QueueOptions {
  dbPath: string;
  rerunThresholdMs: number;
  defaultLeaseMs: number;
}

type Row = Record<string, unknown>;

const s = (row: Row, key: string): string => String(row[key]);
const n = (row: Row, key: string): number => Number(row[key]);
const ns = (row: Row, key: string): string | null =>
  row[key] === null || row[key] === undefined ? null : String(row[key]);
const nn = (row: Row, key: string): number | null =>
  row[key] === null || row[key] === undefined ? null : Number(row[key]);

const rows = (value: unknown[]): Row[] => value as unknown as Row[];
const row = (value: unknown): Row | undefined => value as Row | undefined;

/**
 * SQLite-backed durable queue.
 *
 * All state transitions run inside BEGIN IMMEDIATE transactions, which
 * serializes claims and result saves across processes sharing the database.
 *
 * Lease validity is always derived from stored timestamps (never from
 * in-process timers), so a restarted service keeps the original deadlines for
 * unfinished cases.
 */
export class Queue {
  private readonly db: DatabaseSync;
  readonly rerunThresholdMs: number;
  readonly defaultLeaseMs: number;
  readonly maxValidReplicas = MAX_VALID_REPLICAS;

  constructor(options: QueueOptions) {
    if (!Number.isFinite(options.rerunThresholdMs) || options.rerunThresholdMs < 0) {
      throw new Error('rerunThresholdMs must be a non-negative number');
    }
    if (!Number.isFinite(options.defaultLeaseMs) || options.defaultLeaseMs <= 0) {
      throw new Error('defaultLeaseMs must be a positive number');
    }
    this.rerunThresholdMs = options.rerunThresholdMs;
    this.defaultLeaseMs = options.defaultLeaseMs;

    if (options.dbPath !== ':memory:') {
      mkdirSync(dirname(options.dbPath), { recursive: true });
    }
    this.db = new DatabaseSync(options.dbPath, { timeout: 5000 });
    this.db.exec(`
      PRAGMA journal_mode = WAL;
      PRAGMA synchronous = NORMAL;
      PRAGMA foreign_keys = ON;
      PRAGMA busy_timeout = 5000;
    `);
    this.migrate();
  }

  private migrate(): void {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS cases (
        case_id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        params_json TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN ('pending', 'completed')),
        created_at INTEGER NOT NULL,
        finalized_at INTEGER,
        final_replica_id TEXT,
        final_worker_id TEXT,
        final_status TEXT CHECK (final_status IN ('success', 'failure')),
        final_result_json TEXT,
        final_saved_at INTEGER
      );

      CREATE TABLE IF NOT EXISTS replicas (
        replica_id TEXT PRIMARY KEY,
        case_id TEXT NOT NULL REFERENCES cases(case_id) ON DELETE CASCADE,
        worker_id TEXT NOT NULL,
        attempt INTEGER NOT NULL,
        claimed_at INTEGER NOT NULL,
        lease_ms INTEGER NOT NULL,
        lease_expires_at INTEGER NOT NULL,
        last_heartbeat_at INTEGER NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('active', 'saved', 'superseded')),
        result_status TEXT CHECK (result_status IN ('success', 'failure')),
        result_json TEXT,
        saved_at INTEGER
      );

      CREATE INDEX IF NOT EXISTS replicas_case_idx
        ON replicas(case_id, state, lease_expires_at);
      CREATE INDEX IF NOT EXISTS replicas_worker_idx
        ON replicas(worker_id, state);

      CREATE TABLE IF NOT EXISTS meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
      );
    `);
    this.db
      .prepare(
        `INSERT INTO meta(key, value) VALUES ('schema_version', '1')
         ON CONFLICT(key) DO NOTHING`,
      )
      .run();
  }

  close(): void {
    this.db.close();
  }

  configView(): QueueConfigView {
    return {
      rerunThresholdMs: this.rerunThresholdMs,
      defaultLeaseMs: this.defaultLeaseMs,
      maxValidReplicas: this.maxValidReplicas,
    };
  }

  private tx<T>(fn: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn();
      this.db.exec('COMMIT');
      return result;
    } catch (err) {
      try {
        this.db.exec('ROLLBACK');
      } catch {
        // The original error is the useful one.
      }
      throw err;
    }
  }

  submitCase(input: SubmitCaseInput): CaseSummary {
    if (typeof input.name !== 'string' || input.name.trim() === '') {
      throw new QueueError(400, 'invalid_input', 'name must be a non-empty string');
    }
    if (
      input.params !== undefined &&
      (input.params === null || typeof input.params !== 'object' || Array.isArray(input.params))
    ) {
      throw new QueueError(400, 'invalid_input', 'params must be a JSON object');
    }
    const params = input.params ?? {};
    const caseId =
      typeof input.caseId === 'string' && input.caseId !== '' ? input.caseId : randomUUID();
    const now = Date.now();

    this.tx(() => {
      const existing = this.db.prepare('SELECT case_id FROM cases WHERE case_id = ?').get(caseId);
      if (existing) {
        throw new QueueError(409, 'case_exists', `case ${caseId} already exists`);
      }
      this.db
        .prepare(
          `INSERT INTO cases(case_id, name, params_json, status, created_at)
           VALUES (?, ?, ?, 'pending', ?)`,
        )
        .run(caseId, input.name, JSON.stringify(params), now);
    });

    return this.getCase(caseId);
  }

  getCase(caseId: string): CaseSummary {
    const caseRow = row(this.db.prepare('SELECT * FROM cases WHERE case_id = ?').get(caseId));
    if (!caseRow) {
      throw new QueueError(404, 'case_not_found', `case ${caseId} not found`);
    }
    const status = s(caseRow, 'status') as 'pending' | 'completed';
    const now = Date.now();
    const replicas = rows(
      this.db
        .prepare('SELECT * FROM replicas WHERE case_id = ? ORDER BY claimed_at ASC, attempt ASC')
        .all(caseId),
    ).map((replica) => this.toReplicaView(replica, status, now));

    return {
      caseId: s(caseRow, 'case_id'),
      name: s(caseRow, 'name'),
      params: JSON.parse(s(caseRow, 'params_json')) as Record<string, unknown>,
      status,
      createdAt: n(caseRow, 'created_at'),
      finalizedAt: nn(caseRow, 'finalized_at'),
      final: status === 'completed' ? finalFromRow(caseRow) : null,
      replicas,
    };
  }

  listCases(): CaseListEntry[] {
    const now = Date.now();
    const result = rows(
      this.db
        .prepare(
          `SELECT c.case_id, c.name, c.status, c.created_at, c.finalized_at,
                  c.final_replica_id, c.final_worker_id, c.final_status,
                  c.final_result_json, c.final_saved_at,
                  COUNT(r.replica_id) AS total_replicas,
                  COALESCE(SUM(CASE WHEN r.state = 'active'
                                     AND r.lease_expires_at > ?
                                     AND c.status = 'pending' THEN 1 ELSE 0 END), 0) AS valid_replicas
           FROM cases c
           LEFT JOIN replicas r ON r.case_id = c.case_id
           GROUP BY c.case_id
           ORDER BY c.created_at ASC, c.case_id ASC`,
        )
        .all(now),
    );
    return result.map((caseRow) => {
      const status = s(caseRow, 'status') as 'pending' | 'completed';
      return {
        caseId: s(caseRow, 'case_id'),
        name: s(caseRow, 'name'),
        status,
        createdAt: n(caseRow, 'created_at'),
        finalizedAt: nn(caseRow, 'finalized_at'),
        final: status === 'completed' ? finalFromRow(caseRow) : null,
        validReplicas: n(caseRow, 'valid_replicas'),
        totalReplicas: n(caseRow, 'total_replicas'),
      };
    });
  }

  stats(): QueueStats {
    const now = Date.now();
    const grouped = rows(
      this.db.prepare('SELECT status, COUNT(*) AS n FROM cases GROUP BY status').all(),
    );
    const counts: Record<string, number> = { pending: 0, completed: 0 };
    for (const item of grouped) counts[s(item, 'status')] = n(item, 'n');

    const valid = row(
      this.db
        .prepare(
          `SELECT COUNT(*) AS n
           FROM replicas r JOIN cases c ON c.case_id = r.case_id
           WHERE r.state = 'active' AND r.lease_expires_at > ? AND c.status = 'pending'`,
        )
        .get(now),
    );
    const total = row(this.db.prepare('SELECT COUNT(*) AS n FROM replicas').get());
    return {
      pendingCases: counts.pending ?? 0,
      completedCases: counts.completed ?? 0,
      validReplicas: n(valid ?? {}, 'n'),
      totalReplicas: n(total ?? {}, 'n'),
    };
  }

  /**
   * Claim one case for a worker.
   *
   * Priority:
   *  1. Pending cases with zero currently valid replicas (never claimed, or
   *     every lease has expired). Oldest case first.
   *  2. Only when no priority-1 case exists: a pending case with exactly one
   *     valid replica whose age (counted from the claim grant) has reached
   *     the rerun threshold. This adds the second (and final) valid replica.
   *
   * Returns null when nothing is dispatchable.
   */
  claim(workerId: string, leaseMs?: number): ClaimedReplica | null {
    if (typeof workerId !== 'string' || workerId.trim() === '') {
      throw new QueueError(400, 'invalid_input', 'workerId must be a non-empty string');
    }
    const lease = leaseMs ?? this.defaultLeaseMs;
    if (!Number.isFinite(lease) || lease <= 0) {
      throw new QueueError(400, 'invalid_input', 'leaseMs must be a positive number');
    }

    return this.tx(() => {
      const now = Date.now();
      const pending = rows(
        this.db
          .prepare(
            `SELECT c.case_id, c.name, c.params_json, c.created_at,
                    COUNT(r.replica_id) AS replica_count,
                    COALESCE(SUM(CASE WHEN r.state = 'active' AND r.lease_expires_at > ?
                                      THEN 1 ELSE 0 END), 0) AS valid_count,
                    MIN(CASE WHEN r.state = 'active' AND r.lease_expires_at > ?
                             THEN r.claimed_at END) AS oldest_valid_claimed_at
             FROM cases c
             LEFT JOIN replicas r ON r.case_id = c.case_id
             WHERE c.status = 'pending'
             GROUP BY c.case_id`,
          )
          .all(now, now),
      );

      const byAge = (a: Row, b: Row) =>
        n(a, 'created_at') - n(b, 'created_at') || s(a, 'case_id').localeCompare(s(b, 'case_id'));

      let chosen: Row | undefined = pending
        .filter((item) => n(item, 'valid_count') === 0)
        .sort(byAge)[0];

      if (!chosen) {
        chosen = pending
          .filter(
            (item) =>
              n(item, 'valid_count') === 1 &&
              n(item, 'valid_count') < this.maxValidReplicas &&
              ns(item, 'oldest_valid_claimed_at') !== null &&
              now - n(item, 'oldest_valid_claimed_at') >= this.rerunThresholdMs,
          )
          .sort(
            (a, b) =>
              n(a, 'oldest_valid_claimed_at') - n(b, 'oldest_valid_claimed_at') || byAge(a, b),
          )[0];
      }
      if (!chosen) return null;

      const replicaId = randomUUID();
      const attempt = n(chosen, 'replica_count') + 1;
      const leaseExpiresAt = now + lease;
      this.db
        .prepare(
          `INSERT INTO replicas(
             replica_id, case_id, worker_id, attempt, claimed_at, lease_ms,
             lease_expires_at, last_heartbeat_at, state
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'active')`,
        )
        .run(replicaId, s(chosen, 'case_id'), workerId, attempt, now, lease, leaseExpiresAt, now);

      return {
        replicaId,
        caseId: s(chosen, 'case_id'),
        name: s(chosen, 'name'),
        params: JSON.parse(s(chosen, 'params_json')) as Record<string, unknown>,
        attempt,
        workerId,
        claimedAt: now,
        leaseMs: lease,
        leaseExpiresAt,
      };
    });
  }

  heartbeat(replicaId: string): HeartbeatResult {
    return this.tx(() => {
      const replica = row(
        this.db
          .prepare(
            `SELECT r.*, c.status AS case_status
             FROM replicas r JOIN cases c ON c.case_id = r.case_id
             WHERE r.replica_id = ?`,
          )
          .get(replicaId),
      );
      if (!replica) {
        throw new QueueError(404, 'replica_not_found', `replica ${replicaId} not found`);
      }
      const caseStatus = s(replica, 'case_status') as 'pending' | 'completed';
      if (caseStatus === 'completed') {
        throw new QueueError(409, 'already_finalized', 'case already has a final result', {
          caseId: s(replica, 'case_id'),
        });
      }
      if (s(replica, 'state') !== 'active') {
        throw new QueueError(409, 'not_eligible', 'replica is no longer active', {
          state: s(replica, 'state'),
        });
      }
      const now = Date.now();
      if (n(replica, 'lease_expires_at') <= now) {
        throw new QueueError(409, 'lease_expired', 'replica lease has expired', {
          caseId: s(replica, 'case_id'),
          leaseExpiresAt: n(replica, 'lease_expires_at'),
        });
      }
      const leaseMs = n(replica, 'lease_ms');
      const leaseExpiresAt = now + leaseMs;
      this.db
        .prepare(`UPDATE replicas SET lease_expires_at = ?, last_heartbeat_at = ? WHERE replica_id = ?`)
        .run(leaseExpiresAt, now, replicaId);
      return {
        replicaId,
        caseId: s(replica, 'case_id'),
        leaseMs,
        leaseExpiresAt,
        caseStatus,
      };
    });
  }

  /**
   * Persist a result. The first successful save becomes the only final result;
   * every later save for that case is rejected. A save requires the replica to
   * still be active and its lease to still be valid.
   */
  saveResult(replicaId: string, status: 'success' | 'failure', result: unknown): FinalResult {
    if (status !== 'success' && status !== 'failure') {
      throw new QueueError(400, 'invalid_input', 'status must be "success" or "failure"');
    }
    return this.tx(() => {
      const replica = row(
        this.db.prepare('SELECT * FROM replicas WHERE replica_id = ?').get(replicaId),
      );
      if (!replica) {
        throw new QueueError(404, 'replica_not_found', `replica ${replicaId} not found`);
      }
      const caseId = s(replica, 'case_id');
      const caseRow = row(this.db.prepare('SELECT * FROM cases WHERE case_id = ?').get(caseId));
      if (!caseRow) {
        throw new QueueError(404, 'case_not_found', `case ${caseId} not found`);
      }
      if (s(caseRow, 'status') === 'completed') {
        throw new QueueError(
          409,
          'already_finalized',
          'another replica already saved the final result',
          { caseId, final: finalFromRow(caseRow) },
        );
      }
      const now = Date.now();
      if (s(replica, 'state') !== 'active') {
        throw new QueueError(409, 'not_eligible', 'replica is no longer active', {
          state: s(replica, 'state'),
        });
      }
      if (n(replica, 'lease_expires_at') <= now) {
        throw new QueueError(
          409,
          'lease_expired',
          'replica lease expired before the result was saved',
          { caseId, leaseExpiresAt: n(replica, 'lease_expires_at') },
        );
      }

      // Serialize before writing so unserializable results (e.g. cycles) are
      // rejected without leaving a half-applied transaction.
      let resultJson: string;
      try {
        const serialized = JSON.stringify(result ?? null);
        if (serialized === undefined) {
          throw new QueueError(400, 'invalid_result', 'result must be JSON-serializable');
        }
        resultJson = serialized;
      } catch (err) {
        if (err instanceof QueueError) throw err;
        throw new QueueError(400, 'invalid_result', 'result must be JSON-serializable');
      }
      this.db
        .prepare(
          `UPDATE replicas
           SET state = 'saved', result_status = ?, result_json = ?, saved_at = ?
           WHERE replica_id = ?`,
        )
        .run(status, resultJson, now, replicaId);
      this.db
        .prepare(
          `UPDATE replicas SET state = 'superseded'
           WHERE case_id = ? AND state = 'active' AND replica_id <> ?`,
        )
        .run(caseId, replicaId);
      this.db
        .prepare(
          `UPDATE cases
           SET status = 'completed', finalized_at = ?, final_replica_id = ?,
               final_worker_id = ?, final_status = ?, final_result_json = ?,
               final_saved_at = ?
           WHERE case_id = ? AND status = 'pending'`,
        )
        .run(now, replicaId, s(replica, 'worker_id'), status, resultJson, now, caseId);

      const after = row(this.db.prepare('SELECT * FROM cases WHERE case_id = ?').get(caseId));
      if (!after || ns(after, 'final_replica_id') !== replicaId) {
        // Cannot happen while the transaction is serialized, but kept as a
        // safety net so a corrupted race can never be reported as a win.
        throw new QueueError(
          409,
          'already_finalized',
          'another replica won the final save race',
          { caseId, final: after ? finalFromRow(after) : null },
        );
      }
      return finalFromRow(after) as FinalResult;
    });
  }

  private toReplicaView(replica: Row, caseStatus: 'pending' | 'completed', now: number): ReplicaView {
    const state = s(replica, 'state');
    const expired = state === 'active' && n(replica, 'lease_expires_at') <= now;
    const outcome: ReplicaView['outcome'] =
      state === 'saved' ? 'saved' : state === 'superseded' ? 'superseded' : expired ? 'expired' : 'active';
    const claimedAt = n(replica, 'claimed_at');
    return {
      replicaId: s(replica, 'replica_id'),
      workerId: s(replica, 'worker_id'),
      attempt: n(replica, 'attempt'),
      claimedAt,
      ageMs: Math.max(0, now - claimedAt),
      leaseMs: n(replica, 'lease_ms'),
      leaseExpiresAt: n(replica, 'lease_expires_at'),
      lastHeartbeatAt: n(replica, 'last_heartbeat_at'),
      valid: caseStatus === 'pending' && outcome === 'active',
      outcome,
    };
  }
}

function finalFromRow(caseRow: Row): FinalResult | null {
  const replicaId = ns(caseRow, 'final_replica_id');
  if (replicaId === null) return null;
  const resultJson = ns(caseRow, 'final_result_json');
  return {
    replicaId,
    workerId: s(caseRow, 'final_worker_id'),
    status: s(caseRow, 'final_status') as 'success' | 'failure',
    result: resultJson === null ? null : (JSON.parse(resultJson) as unknown),
    savedAt: n(caseRow, 'final_saved_at'),
  };
}
