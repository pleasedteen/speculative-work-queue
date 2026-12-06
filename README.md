# Parser compatibility queue

A local, durable, multi-worker queue for running parser-compatibility cases.
Cases are safe to rerun, state lives in SQLite, and the service can be restarted
without losing accepted work or saved results.

```text
submit ──► SQLite (cases + replicas) ◄── claim / heartbeat / save ──► workers
                ▲
                └── HTTP service (src/server.ts) ── one case per worker at a time
```

## Quick start

```bash
npm install
npm run verify        # builds, then runs the full end-to-end proof (< 80s)
```

To run the system by hand:

```bash
npm run queue                                  # service on 127.0.0.1:4780, db in data/queue.sqlite

# in another terminal, one or more workers:
npm run worker
WORKER_ID=worker-b npm run worker

# submit and inspect:
node --no-warnings dist/src/cli.js submit gated-parser --params '{"gateName":"go","maxWaitMs":5000}'
node --no-warnings dist/src/cli.js submit fast --params '{"delayMs":200}'
node --no-warnings dist/src/cli.js list
node --no-warnings dist/src/cli.js show <caseId>
node --no-warnings dist/src/cli.js wait <caseId>
```

`npm run verify` starts everything itself (service + several workers on a
scratch database) and prints a readable PASS/FAIL report. It uses different
ports and a `verify-out/` database, so it will not touch your normal `data/`.

## How the rules are implemented

### Dispatch priority (`Queue.claim`, `src/queue.ts`)

Every claim runs in one `BEGIN IMMEDIATE` transaction, so two workers can never
be granted the same slot:

1. **First**: any pending case with **zero valid replicas** (never claimed, or
   all leases expired), oldest first.
2. **Only if none exist**: a pending case with **exactly one valid replica**
   whose age — counted from the moment the claim was granted — is at least the
   rerun threshold. This grants the second replica.
3. Otherwise: nothing is dispatchable; the worker polls.

A replica's age uses `claimed_at`, so restarting the service does not reset it.
There are never more than **two valid replicas** per case (`maxValidReplicas = 2`):
a case with two valid replicas is simply not dispatchable.

A renewed lease keeps a replica valid, but does not reset `claimed_at`, so a slow
case still becomes rerun-eligible once the threshold passes.

### Rerun eligibility (`rerunThresholdMs`)

A case becomes eligible for a rerun replica once its existing valid replica is
older than `rerunThresholdMs`. This applies to **first reruns and later
backfills**: as long as at least one valid replica exceeds the threshold and
fewer than two valid replicas exist, another idle worker may take the case.

Configure it with `QUEUE_RERUN_THRESHOLD_MS` (service, default `5000`). The
service reports the effective value via `GET /config`.

### Worker occupancy (`src/worker.ts`)

A worker executes one case at a time. It spawns a child process for the case and
stays busy until that child's `exit` event fires — even if its lease/heartbeat
fails or another replica saves first. It only issues its next claim after the
current child has actually exited. There is no abandoned work in flight.

### Saving results

Saving requires the replica to still be **active** and its **lease to be valid**
(`lease_expires_at > now`), and the case must not already be finalized. All
checks and writes sit in one transaction, so the first successful save wins and
every later save gets `409 already_finalized`. Losers are marked `superseded`
and the winning replica is recorded as `saved`.

### Restart behavior

Lease deadlines are timestamps in SQLite; nothing is held in memory. After a
restart:

- accepted cases and saved final results are still queryable;
- unfinished replicas keep their **original** `lease_expires_at`;
- a still-valid replica can heartbeat (extend) or save;
- once every lease expires, the case has zero valid replicas and is claimable
  again (a new attempt number is issued).

WAL mode plus `BEGIN IMMEDIATE` keeps crashes and concurrent access consistent.

## HTTP API

| Method | Path | Purpose |
| --- | --- | --- |
| `POST` | `/cases` | Submit `{ caseId?, name, params? }` → 201 summary |
| `GET` | `/cases` | List all cases with status and replica counts |
| `GET` | `/cases/:id` | Full summary: params, final result, every replica |
| `POST` | `/claim` | `{ workerId, leaseMs? }` → `{ replica: … \| null }` |
| `POST` | `/heartbeat` | `{ replicaId }` → refreshed lease |
| `POST` | `/results` | `{ replicaId, status, result }` → 201 `{ saved, final }` |
| `GET` | `/config` | Effective `rerunThresholdMs`, `defaultLeaseMs`, cap |
| `GET` | `/stats` | Counts for pending/completed cases and replicas |
| `GET` | `/health` | Liveness |

Errors use `{ "error": { "code", "message", "details?" } }` with HTTP status
`400 / 404 / 409`.

Example with curl:

```bash
curl -s localhost:4780/cases -H 'content-type: application/json' \
  -d '{"name":"gated-parser","params":{"gateName":"go","maxWaitMs":5000}}'
curl -s localhost:4780/cases/<caseId>
```

## Configuration

Service (`src/config.ts`):

| Variable | Default | Meaning |
| --- | --- | --- |
| `QUEUE_PORT` | `4780` | HTTP port |
| `QUEUE_HOST` | `127.0.0.1` | Bind address |
| `QUEUE_DB` | `data/queue.sqlite` | SQLite file |
| `QUEUE_RERUN_THRESHOLD_MS` | `5000` | Rerun eligibility age |
| `QUEUE_LEASE_MS` | `30000` | Default lease length |

Worker:

| Variable | Default | Meaning |
| --- | --- | --- |
| `QUEUE_URL` | `http://127.0.0.1:4780` | Service URL |
| `WORKER_ID` | `worker-<pid>` | Stable worker identity |
| `WORKER_LEASE_MS` | `30000` | Lease requested per claim |
| `WORKER_HEARTBEAT_MS` | `5000` | Heartbeat interval |
| `WORKER_POLL_MS` | `500` | Idle poll interval |
| `WORKER_CASES_MANIFEST` | `cases/manifest.json` | Case-name → script map |
| `WORKER_LOG` | (stderr/stdout) | JSONL log file |
| `CASE_CONTROL_DIR` | (none) | Where gated cases look for gate files |

## Local cases (`cases/`)

All cases run as standalone TypeScript processes, so their start and exit can be
controlled with files:

- `fast` — `{ delayMs?, exitCode? }`, exits success/failure after a delay.
- `slow-parser` — `{ delayMs?, exitCode? }`, a deliberate slow parse.
- `gated-parser` — the full control fixture:
  - `startGateName` — wait for `gate-<name>[-a<attempt>]` before starting;
  - `gateName` — wait for `gate-<name>[-a<attempt>]` before exiting;
  - `gatePerAttempt` — separate gate per replica (`-a1`, `-a2`);
  - `maxWaitMs` / `exitCode`.

`manifest.json` maps case names to scripts. To release a gate:

```bash
touch "$CASE_CONTROL_DIR/gate-go"          # or e.g. gate-go-a1 with gatePerAttempt
```

The gated case also writes `start-<caseId>-a<n>.json` and
`finish-<caseId>-a<n>.json` markers, which the verifier uses to reason about
timing without parsing logs.

## What `npm run verify` proves

The harness (`scripts/verify.ts`) spins up its own service and workers and
checks, in order:

- **A — rerun competition**: an unclaimed case is dispatched before a rerun; a
  second replica appears only after the threshold; a third is refused; two saves
  race and exactly one becomes final, the loser being rejected; the ledger shows
  one `saved` and one `superseded`.
- **B — start gate and one touch at a time**: a child blocked before its gate
  keeps its worker occupied; an idle worker cannot take the case before the
  threshold; the case completes only after both gates are released.
- **C — occupancy past lost eligibility**: a replica whose case is finalized by
  another worker keeps its child running, never submits, and takes fresh queued
  work only after its child exits.
- **D — restart recovery**: saved results survive a `SIGKILL` restart; in-flight
  leases keep their original deadlines; a valid replica can renew and save; an
  expired lease can be re-claimed as a new attempt; a real worker holding a claim
  across a restart finishes normally.

The whole run finishes in roughly 11 seconds and prints `RESULT: PASS`.
