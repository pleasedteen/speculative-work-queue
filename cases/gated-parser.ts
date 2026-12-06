/**
 * Fully gated local case: the harness controls both when execution starts and
 * when it exits by dropping gate files into CASE_CONTROL_DIR.
 *
 * Params:
 *   gateName       Finish gate name. The case exits once
 *                  $CASE_CONTROL_DIR/gate-<gateName>[-a<attempt>] exists.
 *   startGateName  Optional start gate. If set, the case first waits for
 *                  $CASE_CONTROL_DIR/gate-<startGateName>[-a<attempt>] before
 *                  doing any work, then waits for the finish gate.
 *   gatePerAttempt Give each replica its own gate suffix (-a<attempt>).
 *   maxWaitMs      Bail out after this long (exit code 4). Default 25000.
 *   exitCode       Exit code once released. Default 0.
 *
 * Along the way it writes start/finish marker files so tests can observe the
 * exact timing without parsing stdout.
 */
const fs = require('node:fs');
const path = require('node:path');

const params = JSON.parse(process.env.QUEUE_CASE_PARAMS || '{}');
const gateName = String(params.gateName ?? process.env.QUEUE_CASE_ID ?? 'default');
const startGateName = params.startGateName ? String(params.startGateName) : null;
const maxWaitMs = Number(params.maxWaitMs ?? 25000);
const exitCode = Number(params.exitCode ?? 0);
const controlDir = process.env.CASE_CONTROL_DIR || '';
const attempt = process.env.QUEUE_ATTEMPT ?? '1';
const tag = `${process.env.QUEUE_CASE_ID}-a${attempt}`;
const suffix = params.gatePerAttempt ? `-a${attempt}` : '';
const gatePath = (name: string) => path.join(controlDir, `gate-${name}${suffix}`);

function marker(kind: string, extra: Record<string, unknown> = {}): void {
  if (!controlDir) return;
  fs.writeFileSync(
    path.join(controlDir, `${kind}-${tag}.json`),
    JSON.stringify({
      kind,
      caseId: process.env.QUEUE_CASE_ID,
      attempt: Number(attempt),
      replicaId: process.env.QUEUE_REPLICA_ID,
      workerId: process.env.QUEUE_WORKER_ID,
      pid: process.pid,
      at: Date.now(),
      ...extra,
    }),
  );
}

/** Resolve once the gate file appears, or reject on timeout. */
function waitForGate(gateFile: string, label: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const started = Date.now();
    const poll = setInterval(() => {
      if (fs.existsSync(gateFile)) {
        clearInterval(poll);
        resolve();
        return;
      }
      if (Date.now() - started >= maxWaitMs) {
        clearInterval(poll);
        marker('finish', { exitCode: 4, timedOut: label });
        console.log(`gated-parser: timed out waiting for ${label} gate`);
        process.exit(4);
      }
    }, 40);
    // Keep the gate loop referenced; the process should stay alive until told
    // to finish (or until the timeout above fires).
    void reject;
  });
}

async function main(): Promise<void> {
  console.log(
    `gated-parser: replica=${process.env.QUEUE_REPLICA_ID} attempt=${attempt} ` +
      `startGate=${startGateName ?? 'none'} finishGate=${gateName}`,
  );

  if (startGateName) {
    await waitForGate(gatePath(startGateName), 'start');
  }
  marker('start', { gateFile: gatePath(gateName) });
  console.log('gated-parser: running');

  await waitForGate(gatePath(gateName), 'finish');
  marker('finish', { exitCode });
  console.log('gated-parser: done');
  process.exit(exitCode);
}

main().catch((err) => {
  console.error('gated-parser: error', err);
  process.exit(5);
});
