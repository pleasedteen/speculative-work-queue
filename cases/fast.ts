// Fast success case. Params: { delayMs?: number, exitCode?: number }
const params = JSON.parse(process.env.QUEUE_CASE_PARAMS || '{}');
const delayMs = Number(params.delayMs ?? 150);
const exitCode = Number(params.exitCode ?? 0);
console.log(`fast: case=${process.env.QUEUE_CASE_NAME} attempt=${process.env.QUEUE_ATTEMPT}`);
setTimeout(() => {
  console.log(exitCode === 0 ? 'fast: parsed ok' : `fast: exiting ${exitCode}`);
  process.exit(exitCode);
}, delayMs);
