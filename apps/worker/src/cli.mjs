#!/usr/bin/env node
import fs from 'node:fs';
import path from 'node:path';
import { startWorker } from './runner.mjs';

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
const configPath = args.config || process.env.VKF_WORKER_CONFIG;

let fileConfig = {};
if (configPath) {
  fileConfig = JSON.parse(fs.readFileSync(path.resolve(configPath), 'utf8'));
}

const agents = args.agents ? JSON.parse(args.agents) : fileConfig.agents;
if (!agents || typeof agents !== 'object' || Object.keys(agents).length === 0) {
  console.error('[worker] no agent profiles configured; pass --agents or set agents in the config file');
  process.exit(2);
}

const config = {
  coordinator: args.coordinator || process.env.VKF_COORDINATOR || fileConfig.coordinator,
  joinToken: args['join-token'] || process.env.VKF_JOIN_TOKEN || fileConfig.joinToken,
  name: args.name || process.env.VKF_WORKER_NAME || fileConfig.name || `worker-${process.platform}`,
  slots: Number(args.slots || process.env.VKF_SLOTS || fileConfig.slots || 1),
  labels: fileConfig.labels || {},
  agents,
  workRoot: path.resolve(args['work-root'] || fileConfig.workRoot || '.vkf/work'),
  stateDir: path.resolve(args['state-dir'] || fileConfig.stateDir || '.vkf/state'),
  leaseWaitMs: Number(fileConfig.leaseWaitMs || 25000),
  keepWorktrees: Boolean(fileConfig.keepWorktrees),
  logger: (line) => console.log(`[worker] ${line}`),
};

if (!config.coordinator) {
  console.error('[worker] coordinator URL is required (--coordinator or coordinator in config)');
  process.exit(2);
}
if (!config.joinToken) {
  console.error('[worker] join token is required (--join-token, VKF_JOIN_TOKEN or config)');
  process.exit(2);
}

const worker = await startWorker(config);
console.log(`[worker] ${config.name} online at ${config.coordinator} (slots=${config.slots})`);
console.log(`[worker] agents: ${Object.keys(config.agents).join(', ')}`);
console.log(`[worker] work root ${config.workRoot}`);

const shutdown = async () => {
  console.log('[worker] draining and shutting down');
  await worker.stop();
  process.exit(0);
};

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
