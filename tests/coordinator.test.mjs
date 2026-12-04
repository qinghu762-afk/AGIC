import assert from 'node:assert/strict';
import test from 'node:test';
import { api, bootCoordinator, registerWorker, sleep } from './helpers.mjs';

const spec = (extra = {}) => ({ repo: { path: '/tmp/does-not-matter' }, agent: 'fake', prompt: 'do the work', ...extra });

test('registration requires the join token and scopes worker tokens correctly', async (t) => {
  const coordinator = await bootCoordinator();
  t.after(() => coordinator.close());

  const denied = await api(coordinator, 'POST', '/v1/workers/register', {
    body: { name: 'nope', platform: 'linux', agents: ['fake'], slots: 1 },
    token: 'wrong-token',
  });
  assert.equal(denied.status, 401);

  const worker = await registerWorker(coordinator);
  assert.match(worker.workerId, /^w_/);
  assert.ok(worker.token.length > 20);
  assert.equal(worker.protocolVersion, 1);

  const forbidden = await api(coordinator, 'POST', '/v1/jobs', { body: spec(), token: worker.token });
  assert.equal(forbidden.status, 403);
  assert.equal(forbidden.body.error, 'FORBIDDEN');
});

test('lease, complete and idempotent replay', async (t) => {
  const coordinator = await bootCoordinator();
  t.after(() => coordinator.close());
  const worker = await registerWorker(coordinator);
  await api(coordinator, 'POST', '/v1/workers/heartbeat', { token: worker.token });

  const created = await api(coordinator, 'POST', '/v1/jobs', { body: spec() });
  assert.equal(created.status, 201);
  assert.equal(created.body.job.state, 'queued');

  const leased = await api(coordinator, 'POST', '/v1/workers/lease', { body: { waitMs: 0 }, token: worker.token });
  assert.equal(leased.status, 200);
  assert.equal(leased.body.job.id, created.body.job.id);
  assert.equal(leased.body.job.state, 'leased');
  assert.equal(leased.body.lease.id, `${created.body.job.id}#1`);

  const empty = await api(coordinator, 'POST', '/v1/workers/lease', { body: { waitMs: 0 }, token: worker.token });
  assert.equal(empty.status, 204);

  const stale = await api(coordinator, 'POST', `/v1/jobs/${created.body.job.id}/complete`, {
    body: { leaseId: 'not-the-lease', status: 'success', exitCode: 0 },
    token: worker.token,
  });
  assert.equal(stale.status, 409);
  assert.equal(stale.body.error, 'LEASE_STALE');

  const done = await api(coordinator, 'POST', `/v1/jobs/${created.body.job.id}/complete`, {
    body: { leaseId: leased.body.lease.id, status: 'success', exitCode: 0, summary: 'fine' },
    token: worker.token,
  });
  assert.equal(done.status, 200);
  assert.equal(done.body.job.state, 'succeeded');
  assert.equal(done.body.idempotent, false);

  const replay = await api(coordinator, 'POST', `/v1/jobs/${created.body.job.id}/complete`, {
    body: { leaseId: leased.body.lease.id, status: 'success', exitCode: 0, summary: 'fine' },
    token: worker.token,
  });
  assert.equal(replay.status, 200);
  assert.equal(replay.body.idempotent, true);

  const conflict = await api(coordinator, 'POST', `/v1/jobs/${created.body.job.id}/complete`, {
    body: { leaseId: leased.body.lease.id, status: 'failure', exitCode: 9, summary: 'different' },
    token: worker.token,
  });
  assert.equal(conflict.status, 409);
  assert.equal(conflict.body.error, 'JOB_ALREADY_TERMINAL');
});

test('an expired lease is requeued and the old worker is fenced out', async (t) => {
  const coordinator = await bootCoordinator({ leaseTtlMs: 300 });
  t.after(() => coordinator.close());
  const worker = await registerWorker(coordinator);
  await api(coordinator, 'POST', '/v1/workers/heartbeat', { token: worker.token });

  const created = await api(coordinator, 'POST', '/v1/jobs', { body: spec() });
  const first = await api(coordinator, 'POST', '/v1/workers/lease', { body: { waitMs: 0 }, token: worker.token });
  assert.equal(first.status, 200);

  await sleep(900);

  const afterSweep = await api(coordinator, 'GET', `/v1/jobs/${created.body.job.id}`);
  assert.equal(afterSweep.body.job.state, 'queued');
  assert.equal(afterSweep.body.job.attempts, 1);

  const second = await api(coordinator, 'POST', '/v1/workers/lease', { body: { waitMs: 0 }, token: worker.token });
  assert.equal(second.status, 200);
  assert.equal(second.body.lease.id, `${created.body.job.id}#2`);

  const zombie = await api(coordinator, 'POST', `/v1/jobs/${created.body.job.id}/complete`, {
    body: { leaseId: first.body.lease.id, status: 'success', exitCode: 0, summary: 'from the dead' },
    token: worker.token,
  });
  assert.equal(zombie.status, 409);

  const fresh = await api(coordinator, 'POST', `/v1/jobs/${created.body.job.id}/complete`, {
    body: { leaseId: second.body.lease.id, status: 'success', exitCode: 0, summary: 'from the live worker' },
    token: worker.token,
  });
  assert.equal(fresh.status, 200);
  assert.equal(fresh.body.job.result.attempt, 2);
});

test('a job that keeps expiring ends up in the dead letter state', async (t) => {
  const coordinator = await bootCoordinator({ leaseTtlMs: 300 });
  t.after(() => coordinator.close());
  const worker = await registerWorker(coordinator);
  await api(coordinator, 'POST', '/v1/workers/heartbeat', { token: worker.token });

  const created = await api(coordinator, 'POST', '/v1/jobs', { body: spec({ maxAttempts: 1 }) });
  await api(coordinator, 'POST', '/v1/workers/lease', { body: { waitMs: 0 }, token: worker.token });
  await sleep(900);

  const job = await api(coordinator, 'GET', `/v1/jobs/${created.body.job.id}`);
  assert.equal(job.body.job.state, 'dead');

  const metrics = await fetch(`${coordinator.url}/metrics`, {
    headers: { authorization: `Bearer ${coordinator.joinToken}` },
  }).then((r) => r.text());
  assert.match(metrics, /vkf_dead_letter_total 1/);
});

test('idempotency key deduplicates job creation', async (t) => {
  const coordinator = await bootCoordinator();
  t.after(() => coordinator.close());

  const first = await api(coordinator, 'POST', '/v1/jobs', { body: spec({ idemKey: 'issue-42' }) });
  const second = await api(coordinator, 'POST', '/v1/jobs', { body: spec({ idemKey: 'issue-42' }) });
  assert.equal(first.status, 201);
  assert.equal(second.status, 200);
  assert.equal(second.body.deduplicated, true);
  assert.equal(second.body.job.id, first.body.job.id);
});

test('workers only receive jobs they can run', async (t) => {
  const coordinator = await bootCoordinator();
  t.after(() => coordinator.close());

  const fakeOnly = await registerWorker(coordinator, { agents: ['fake'] });
  const euWorker = await registerWorker(coordinator, { name: 'eu', agents: ['fake'], labels: { zone: 'eu' } });
  const usWorker = await registerWorker(coordinator, { name: 'us', agents: ['fake'], labels: { zone: 'us' } });
  await api(coordinator, 'POST', '/v1/workers/heartbeat', { token: fakeOnly.token });
  await api(coordinator, 'POST', '/v1/workers/heartbeat', { token: euWorker.token });
  await api(coordinator, 'POST', '/v1/workers/heartbeat', { token: usWorker.token });

  await api(coordinator, 'POST', '/v1/jobs', { body: spec({ agent: 'claude' }) });
  const unmatched = await api(coordinator, 'POST', '/v1/workers/lease', { body: { waitMs: 0 }, token: fakeOnly.token });
  assert.equal(unmatched.status, 204);

  await api(coordinator, 'POST', '/v1/jobs', { body: spec({ requires: { labels: { zone: 'us' } } }) });
  const wrongLabel = await api(coordinator, 'POST', '/v1/workers/lease', { body: { waitMs: 0 }, token: fakeOnly.token });
  assert.equal(wrongLabel.status, 204);

  const euMiss = await api(coordinator, 'POST', '/v1/workers/lease', { body: { waitMs: 0 }, token: euWorker.token });
  assert.equal(euMiss.status, 204);

  const matched = await api(coordinator, 'POST', '/v1/workers/lease', { body: { waitMs: 0 }, token: usWorker.token });
  assert.equal(matched.status, 200);
  assert.equal(matched.body.job.spec.requires.labels.zone, 'us');
});
