#!/usr/bin/env node
import process from 'node:process';

function parseArgs(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (!token.startsWith('--')) continue;
    const key = token.slice(2);
    const next = argv[i + 1];
    if (next && !next.startsWith('--')) {
      args[key] = next;
      i += 1;
    } else {
      args[key] = 'true';
    }
  }
  return args;
}

const args = parseArgs(process.argv.slice(2));
const coordinator = (args.coordinator || process.env.VKF_COORDINATOR || 'http://127.0.0.1:8787').replace(/\/$/, '');
const token = args.token || process.env.VKF_JOIN_TOKEN;
const repo = args.repo || process.cwd();
const agent = args.agent || 'claude';
const prompt = args.prompt;

if (!token) {
  console.error('missing --token (or VKF_JOIN_TOKEN)');
  process.exit(2);
}
if (!prompt) {
  console.error('missing --prompt');
  process.exit(2);
}

const headers = { authorization: `Bearer ${token}`, 'content-type': 'application/json' };

async function json(pathname, init = {}) {
  const response = await fetch(`${coordinator}${pathname}`, { ...init, headers: { ...headers, ...(init.headers || {}) } });
  const text = await response.text();
  if (!response.ok) throw new Error(`${response.status} ${text}`);
  return text ? JSON.parse(text) : null;
}

const created = await json('/v1/jobs', {
  method: 'POST',
  body: JSON.stringify({
    repo: { path: repo, ref: args.ref || null },
    agent,
    prompt,
    timeoutMs: Number(args.timeout || 1800000),
    requires: args.platform ? { platform: args.platform } : {},
    metadata: { source: 'dispatch-example' },
  }),
});

const jobId = created.job.id;
console.log(`job ${jobId} queued on ${coordinator}`);

let cursor = 0;
const started = Date.now();

for (;;) {
  const { events } = await json(`/v1/jobs/${jobId}/events?after=${cursor}`);
  for (const event of events) {
    cursor = event.seq;
    const tag = event.stream === 'stderr' ? '!' : ' ';
    console.log(`${tag} [${event.seq}] ${event.message}`);
  }

  const { job } = await json(`/v1/jobs/${jobId}`);
  if (['succeeded', 'failed', 'canceled', 'dead'].includes(job.state)) {
    const seconds = ((Date.now() - started) / 1000).toFixed(1);
    console.log(`\nstate: ${job.state} (${seconds}s, attempt ${job.attempts}/${job.maxAttempts})`);
    if (job.result) {
      console.log(`summary: ${job.result.summary}`);
      if (job.result.diffstat) console.log(`\n${job.result.diffstat}`);
      for (const artifact of job.result.artifacts) console.log(`artifact: ${artifact.path} (${artifact.size} bytes)`);
    }
    process.exit(job.state === 'succeeded' ? 0 : 1);
  }

  await new Promise((resolve) => setTimeout(resolve, 700));
}
