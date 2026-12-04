#!/usr/bin/env node
// End-to-end demo: coordinator + worker + a real git worktree job.
// Runs entirely in this process tree, cleans up after itself, exits non-zero on failure.

import fs from 'node:fs';
import fsp from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { spawnSync } from 'node:child_process';
import { startCoordinator } from '../apps/coordinator/src/server.mjs';
import { startWorker } from '../apps/worker/src/runner.mjs';

const line = (char = '─') => console.log(char.repeat(64));
const step = (n, text) => console.log(`\n[${n}] ${text}`);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const root = await fsp.mkdtemp(path.join(os.tmpdir(), 'vkf-demo-'));
const repo = path.join(root, 'demo-repo');
const agentFile = path.join(root, 'demo-agent.mjs');

function gitInit(dir) {
  fs.mkdirSync(dir, { recursive: true });
  const run = (args) => spawnSync('git', args, { cwd: dir, encoding: 'utf8', windowsHide: true });
  run(['init', '-q', '-b', 'main']);
  run(['config', 'user.email', 'demo@example.com']);
  run(['config', 'user.name', 'Demo']);
  fs.writeFileSync(path.join(dir, 'README.md'), '# demo repo\n', 'utf8');
  run(['add', '-A']);
  const commit = run(['commit', '-q', '-m', 'init']);
  if (commit.status !== 0) throw new Error(commit.stderr);
}

const agentSource = `import fs from 'node:fs';
let prompt = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => { prompt += chunk; });
process.stdin.on('end', () => {
  console.log('demo agent: received prompt (' + prompt.length + ' bytes)');
  console.log('demo agent: writing NOTES.md');
  fs.writeFileSync('NOTES.md', 'prompt bytes: ' + prompt.length + '\\n');
  console.log('demo agent: done');
});
`;

line('═');
console.log('vk-federated 本地演示：一次真实的跨节点任务派发');
line('═');

step(1, '准备一个带提交的 git 仓库');
gitInit(repo);
fs.writeFileSync(agentFile, agentSource, 'utf8');
console.log(`    仓库: ${repo}`);
console.log(`    分支: main (1 个提交)`);

step(2, '启动 coordinator');
const coordinator = await startCoordinator({
  port: 0,
  dataDir: path.join(root, 'coordinator-data'),
  joinToken: 'demo-join-token',
  leaseTtlMs: 30000,
  workerTtlMs: 45000,
  logger: (msg) => console.log(`    · ${msg}`),
});
console.log(`    监听: ${coordinator.url}`);
console.log(`    数据: ${path.join(root, 'coordinator-data')}/journal.jsonl`);

step(3, '启动 worker 并注册');
const worker = await startWorker({
  coordinator: coordinator.url,
  joinToken: 'demo-join-token',
  name: 'demo-worker',
  slots: 1,
  labels: { zone: 'local', os: process.platform },
  agents: { demo: [process.execPath, agentFile] },
  workRoot: path.join(root, 'work'),
  stateDir: path.join(root, 'state'),
  leaseWaitMs: 20000,
  logger: (msg) => console.log(`    · ${msg}`),
});
console.log('    能力: agents=[demo] slots=1 labels={zone:local}');

step(4, '派发任务');
const auth = { authorization: 'Bearer demo-join-token', 'content-type': 'application/json' };
const created = await fetch(`${coordinator.url}/v1/jobs`, {
  method: 'POST',
  headers: auth,
  body: JSON.stringify({
    repo: { path: repo, ref: 'main' },
    agent: 'demo',
    prompt: '给这个仓库补一份 NOTES.md，说明你收到了什么。',
    timeoutMs: 60000,
    metadata: { demo: true },
  }),
}).then((r) => r.json());
const jobId = created.job.id;
console.log(`    job: ${jobId}`);
console.log(`    repo: ${repo} @ main`);

step(5, '跟踪执行（事件流）');
let cursor = 0;
let state = 'queued';
for (let i = 0; i < 120; i += 1) {
  const { events } = await fetch(`${coordinator.url}/v1/jobs/${jobId}/events?after=${cursor}`, {
    headers: auth,
  }).then((r) => r.json());
  for (const event of events) {
    cursor = event.seq;
    console.log(`    [${String(event.seq).padStart(2)}] ${event.stream.padEnd(6)} ${event.message}`);
  }
  const { job } = await fetch(`${coordinator.url}/v1/jobs/${jobId}`, { headers: auth }).then((r) =>
    r.json(),
  );
  state = job.state;
  if (['succeeded', 'failed', 'canceled', 'dead'].includes(state)) break;
  if (i === 0) console.log('    (等待 worker 领取……)');
  await sleep(400);
}

const final = await fetch(`${coordinator.url}/v1/jobs/${jobId}`, { headers: auth }).then((r) =>
  r.json(),
);
step(6, '结果');
console.log(`    状态: ${state}`);
console.log(`    尝试: ${final.job.attempts}/${final.job.maxAttempts}`);
if (final.job.result) {
  console.log(`    摘要: ${final.job.result.summary}`);
  console.log(`    退出码: ${final.job.result.exitCode}`);
  if (final.job.result.diffstat) {
    console.log('    diffstat:');
    for (const row of final.job.result.diffstat.split('\n')) console.log(`      ${row}`);
  }
  for (const artifact of final.job.result.artifacts) {
    const exists = fs.existsSync(artifact.path);
    console.log(`    产物: ${artifact.name} (${artifact.size} bytes, ${exists ? '落盘' : '缺失'})`);
  }
}

step(7, 'worker 状态');
const { workers } = await fetch(`${coordinator.url}/v1/workers`, { headers: auth }).then((r) =>
  r.json(),
);
for (const w of workers) {
  console.log(`    ${w.name}: online=${w.online} inflight=${w.inflight} slots=${w.slots}`);
}

step(8, '指标');
const metrics = await fetch(`${coordinator.url}/metrics`, { headers: auth }).then((r) => r.text());
for (const row of metrics.split('\n').filter((r) => r && !r.startsWith('#'))) {
  console.log(`    ${row}`);
}

await worker.stop();
await coordinator.close();

line();
if (state === 'succeeded') {
  console.log('演示完成：任务经 coordinator 派发 → worker 建 worktree → 执行 agent → 回传产物。');
} else {
  console.log(`演示失败：最终状态 ${state}`);
  process.exitCode = 1;
}
line();
console.log(`运行数据保留在: ${root}`);
