// Deliberately slow case used to force a rerun race.
// Params: { delayMs?: number, exitCode?: number }
const fs = require('node:fs');
const path = require('node:path');

const params = JSON.parse(process.env.QUEUE_CASE_PARAMS || '{}');
const delayMs = Number(params.delayMs ?? 4000);
const exitCode = Number(params.exitCode ?? 0);
const controlDir = process.env.CASE_CONTROL_DIR || '';
const tag = `${process.env.QUEUE_CASE_ID}-a${process.env.QUEUE_ATTEMPT}`;

function marker(kind, extra = {}) {
  if (!controlDir) return;
  fs.writeFileSync(
    path.join(controlDir, `${kind}-${tag}.json`),
    JSON.stringify({ kind, caseId: process.env.QUEUE_CASE_ID, attempt: Number(process.env.QUEUE_ATTEMPT), replicaId: process.env.QUEUE_REPLICA_ID, pid: process.pid, at: Date.now(), ...extra }),
  );
}

marker('start');
console.log(`slow-parser: replica=${process.env.QUEUE_REPLICA_ID} pid=${process.pid} delay=${delayMs}`);
const timer = setTimeout(() => {
  marker('finish', { exitCode });
  console.log(exitCode === 0 ? 'slow-parser: done' : `slow-parser: failing ${exitCode}`);
  process.exit(exitCode);
}, delayMs);
void timer;
