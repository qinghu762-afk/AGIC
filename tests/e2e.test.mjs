import assert from 'node:assert/strict';
import path from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { startWorker } from '../apps/worker/src/runner.mjs';
import { api, bootCoordinator, gitInitRepo, tmpDir, waitFor } from './helpers.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const fixture = path.join(here, 'fixtures', 'fake-agent.mjs');

async function bootWorker(coordinator, root, mode, overrides = {}) {
  return startWorker({
    coordinator: coordinator.url,
    joinToken: coordinator.joinToken,
    name: 'e2e-worker',
    slots: 1,
    labels: {},
    agents: { fake: [process.execPath, fixture, mode] },
    workRoot: path.join(root, 'work'),
    stateDir: path.join(root, 'state'),
    leaseWaitMs: 3000,
    keepWorktrees: false,
    logger: () => {},
    ...overrides,
  });
}

test('a registered worker executes a job and reports artifacts', async (t) => {
  const root = await tmpDir('vkf-e2e');
  const repo = gitInitRepo(path.join(root, 'repo'));
  const coordinator = await bootCoordinator();
  const worker = await bootWorker(coordinator, root, 'success');
  t.after(async () => {
    await worker.stop();
    await coordinator.close();
  });

  const created = await api(coordinator, 'POST', '/v1/jobs', {
    body: { repo: { path: repo }, agent: 'fake', prompt: 'write some notes', timeoutMs: 30000 },
  });
  const jobId = created.body.job.id;

  const finished = await waitFor(
    async () => {
      const response = await api(coordinator, 'GET', `/v1/jobs/${jobId}`);
      return response.body.job.state === 'succeeded' ? response.body.job : null;
    },
    { timeoutMs: 30000 },
  );

  assert.equal(finished.result.exitCode, 0);
  assert.match(finished.result.diffstat, /NOTES\.md/);
  assert.ok(finished.result.artifacts.some((a) => a.name === 'changes.patch'));
  assert.ok(finished.result.artifacts.some((a) => a.name === 'diffstat.txt'));

  const events = await api(coordinator, 'GET', `/v1/jobs/${jobId}/events`);
  assert.ok(events.body.events.length > 0);
  assert.ok(events.body.events.some((e) => e.message.includes('agent wrote NOTES.md')));

  const workers = await api(coordinator, 'GET', '/v1/workers');
  assert.equal(workers.body.workers.length, 1);
  assert.equal(workers.body.workers[0].online, true);
  assert.equal(workers.body.workers[0].inflight, 0);
});

test('a hanging agent is killed at the deadline and reported as failed', async (t) => {
  const root = await tmpDir('vkf-e2e-timeout');
  const repo = gitInitRepo(path.join(root, 'repo'));
  const coordinator = await bootCoordinator();
  const worker = await bootWorker(coordinator, root, 'hang');
  t.after(async () => {
    await worker.stop();
    await coordinator.close();
  });

  const created = await api(coordinator, 'POST', '/v1/jobs', {
    body: { repo: { path: repo }, agent: 'fake', prompt: 'never finish', timeoutMs: 1500 },
  });
  const jobId = created.body.job.id;

  const finished = await waitFor(
    async () => {
      const response = await api(coordinator, 'GET', `/v1/jobs/${jobId}`);
      return ['failed', 'succeeded'].includes(response.body.job.state) ? response.body.job : null;
    },
    { timeoutMs: 30000 },
  );

  assert.equal(finished.state, 'failed');
  assert.match(finished.result.summary, /timed out/);

  const events = await api(coordinator, 'GET', `/v1/jobs/${jobId}/events`);
  assert.ok(events.body.events.some((e) => e.message.includes('exceeded timeout')));
});
