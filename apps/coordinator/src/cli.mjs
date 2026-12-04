#!/usr/bin/env node
import crypto from 'node:crypto';
import path from 'node:path';
import { startCoordinator } from './server.mjs';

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
const joinToken = args['join-token'] || process.env.VKF_JOIN_TOKEN || `jk_${crypto.randomBytes(16).toString('base64url')}`;
const dataDir = path.resolve(args.data || process.env.VKF_DATA_DIR || 'data');

const coordinator = await startCoordinator({
  port: Number(args.port || process.env.VKF_PORT || 8787),
  host: args.host || process.env.VKF_HOST || '0.0.0.0',
  dataDir,
  joinToken,
  leaseTtlMs: Number(args['lease-ttl'] || 60000),
  workerTtlMs: Number(args['worker-ttl'] || 90000),
  logger: (line) => console.log(`[coordinator] ${line}`),
});

if (args.compact === 'true') {
  const seq = coordinator.engine.snapshot();
  console.log(`[coordinator] journal compacted at seq ${seq}`);
}

console.log(`[coordinator] listening on ${coordinator.url}`);
console.log(`[coordinator] data dir ${dataDir}`);
if (!args['join-token'] && !process.env.VKF_JOIN_TOKEN) {
  console.log(`[coordinator] generated join token: ${joinToken}`);
  console.log('[coordinator] set VKF_JOIN_TOKEN to keep it stable across restarts');
}

const shutdown = async () => {
  console.log('[coordinator] shutting down');
  await coordinator.close();
  process.exit(0);
};

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
