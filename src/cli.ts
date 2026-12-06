#!/usr/bin/env node
/**
 * Tiny command-line client for submitting and inspecting cases.
 *
 *   node dist/src/cli.js submit <name> [--params '<json>'] [--case-id id]
 *   node dist/src/cli.js list
 *   node dist/src/cli.js show <caseId>
 *   node dist/src/cli.js config
 *   node dist/src/cli.js stats
 *   node dist/src/cli.js wait <caseId> [--timeout-ms 30000]
 */
import { QueueClient, ApiError } from './client';

const [command, ...rest] = process.argv.slice(2);
const baseUrl = (process.env.QUEUE_URL ?? 'http://127.0.0.1:4780').replace(/\/$/, '');
const client = new QueueClient(baseUrl);

function flag(args: string[], name: string): string | undefined {
  const index = args.indexOf(name);
  return index === -1 ? undefined : args[index + 1];
}

function positional(args: string[]): string[] {
  const out: string[] = [];
  for (let i = 0; i < args.length; i++) {
    if (args[i].startsWith('--')) {
      i++;
      continue;
    }
    out.push(args[i]);
  }
  return out;
}

async function main(): Promise<void> {
  const args = rest;
  switch (command) {
    case 'submit': {
      const [name] = positional(args);
      const paramsRaw = flag(args, '--params');
      const params = paramsRaw ? (JSON.parse(paramsRaw) as Record<string, unknown>) : {};
      const result = await client.submitCase({
        name: name ?? 'fast',
        caseId: flag(args, '--case-id'),
        params,
      });
      console.log(JSON.stringify(result, null, 2));
      return;
    }
    case 'list': {
      console.log(JSON.stringify(await client.listCases(), null, 2));
      return;
    }
    case 'show': {
      const [caseId] = positional(args);
      if (!caseId) throw new Error('usage: cli.js show <caseId>');
      console.log(JSON.stringify(await client.getCase(caseId), null, 2));
      return;
    }
    case 'config':
      console.log(JSON.stringify(await client.config(), null, 2));
      return;
    case 'stats': {
      console.log(JSON.stringify(await client.stats(), null, 2));
      return;
    }
    case 'wait': {
      const [caseId] = positional(args);
      if (!caseId) throw new Error('usage: cli.js wait <caseId>');
      const timeoutMs = Number(flag(args, '--timeout-ms') ?? 30000);
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        const summary = await client.getCase(caseId);
        if (summary.status === 'completed') {
          console.log(JSON.stringify(summary, null, 2));
          return;
        }
        await new Promise((r) => setTimeout(r, 200));
      }
      throw new Error(`timed out waiting for ${caseId}`);
    }
    default:
      console.error('commands: submit | list | show | config | stats | wait');
      process.exit(1);
  }
}

main().catch((err) => {
  if (err instanceof ApiError) {
    console.error(`error ${err.status} ${err.code}: ${err.message}`);
    process.exit(1);
  }
  console.error(String(err));
  process.exit(1);
});
