import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { startCoordinator } from '../apps/coordinator/src/server.mjs';

export async function tmpDir(prefix = 'vkf') {
  return fsp.mkdtemp(path.join(os.tmpdir(), `${prefix}-`));
}

export function gitInitRepo(dir) {
  fs.mkdirSync(dir, { recursive: true });
  const run = (args) => spawnSync('git', args, { cwd: dir, encoding: 'utf8', windowsHide: true });
  run(['init', '-q', '-b', 'main']);
  run(['config', 'user.email', 'fixture@example.com']);
  run(['config', 'user.name', 'Fixture']);
  fs.writeFileSync(path.join(dir, 'README.md'), '# fixture repo\n', 'utf8');
  run(['add', '-A']);
  const commit = run(['commit', '-q', '-m', 'init']);
  if (commit.status !== 0) throw new Error(`git commit failed: ${commit.stderr}`);
  return dir;
}

export async function bootCoordinator(overrides = {}) {
  const dataDir = await tmpDir('vkf-data');
  return startCoordinator({
    dataDir,
    joinToken: 'test-join-token',
    leaseTtlMs: 3000,
    workerTtlMs: 8000,
    sweepIntervalMs: 50,
    ...overrides,
  });
}

export async function api(coordinator, method, pathname, { body, token } = {}) {
  const response = await fetch(`${coordinator.url}${pathname}`, {
    method,
    headers: {
      authorization: `Bearer ${token || coordinator.joinToken}`,
      ...(body === undefined ? {} : { 'content-type': 'application/json' }),
    },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await response.text();
  return { status: response.status, body: text ? JSON.parse(text) : null };
}

export async function registerWorker(coordinator, overrides = {}) {
  const response = await api(coordinator, 'POST', '/v1/workers/register', {
    body: { name: 'test-worker', platform: process.platform, agents: ['fake'], slots: 1, labels: {}, ...overrides },
  });
  if (response.status !== 201) throw new Error(`register failed: ${JSON.stringify(response.body)}`);
  return response.body;
}

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export async function waitFor(predicate, { timeoutMs = 15000, intervalMs = 100 } = {}) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    const value = await predicate();
    if (value) return value;
    await sleep(intervalMs);
  }
  throw new Error('timed out waiting for condition');
}
