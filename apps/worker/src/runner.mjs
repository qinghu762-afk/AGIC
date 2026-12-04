import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import { CoordinatorClient, CoordinatorRequestError } from './client.mjs';
import { executeJob, killTree } from './executor.mjs';

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

export class Worker {
  constructor(config) {
    this.config = config;
    this.client = new CoordinatorClient({ baseUrl: config.coordinator, logger: config.logger });
    this.identity = null;
    this.running = false;
    this.inflight = new Map();
    this.children = new Set();
    this.loopPromise = null;
    this.heartbeatTimer = null;
    this.log = config.logger || (() => {});
  }

  get identityFile() {
    return path.join(this.config.stateDir, 'worker.json');
  }

  async loadIdentity() {
    try {
      const raw = await fsp.readFile(this.identityFile, 'utf8');
      const parsed = JSON.parse(raw);
      if (parsed.workerId && parsed.token) return parsed;
    } catch {
      /* first run */
    }
    return null;
  }

  async saveIdentity(identity) {
    await fsp.mkdir(this.config.stateDir, { recursive: true });
    await fsp.writeFile(this.identityFile, JSON.stringify(identity, null, 2), { mode: 0o600 });
  }

  async start() {
    if (this.running) return this;
    this.running = true;

    this.identity = await this.loadIdentity();
    if (!this.identity) {
      const registered = await this.client.register(this.config.joinToken, {
        name: this.config.name,
        platform: process.platform,
        agents: Object.keys(this.config.agents),
        slots: this.config.slots,
        labels: this.config.labels,
      });
      this.identity = { workerId: registered.workerId, token: registered.token };
      this.leaseTtlMs = registered.leaseTtlMs;
      this.heartbeatIntervalMs = registered.heartbeatIntervalMs;
      await this.saveIdentity(this.identity);
      this.log(`registered as ${this.config.name} (${registered.workerId})`);
    } else {
      this.log(`reusing worker identity ${this.identity.workerId}`);
    }

    this.client.token = this.identity.token;
    this.leaseTtlMs = this.leaseTtlMs || 60000;
    this.heartbeatIntervalMs = this.heartbeatIntervalMs || 20000;

    await this.client.heartbeat();
    this.heartbeatTimer = setInterval(() => {
      this.client.heartbeat().catch((error) => this.log(`heartbeat failed: ${error.code || error.message}`));
    }, this.heartbeatIntervalMs);
    this.heartbeatTimer.unref?.();

    this.loopPromise = this.loop();
    return this;
  }

  async loop() {
    while (this.running) {
      if (this.inflight.size >= this.config.slots) {
        await sleep(250);
        continue;
      }
      try {
        const lease = await this.client.lease(this.config.leaseWaitMs);
        if (!lease) continue;
        this.runJob(lease).catch((error) => this.log(`job ${lease.job.id} crashed: ${error.stack || error.message}`));
      } catch (error) {
        if (error instanceof CoordinatorRequestError && error.status === 401) {
          this.log('coordinator rejected our token, stopping');
          this.running = false;
          break;
        }
        this.log(`lease failed: ${error.code || error.message}`);
        await sleep(1000);
      }
    }
  }

  async runJob({ job, lease }) {
    this.inflight.set(job.id, lease.id);
    const artifactsDir = path.join(this.config.stateDir, 'artifacts', job.id);
    await fsp.mkdir(artifactsDir, { recursive: true });

    const buffer = [];
    const spawned = new Set();
    let leaseAlive = true;
    let flushing = false;

    const flush = async () => {
      if (!leaseAlive || flushing || buffer.length === 0) return;
      flushing = true;
      const batch = buffer.splice(0, 100);
      try {
        await this.client.reportEvents(job.id, lease.id, batch);
      } catch (error) {
        if (error.status === 409) {
          leaseAlive = false;
          this.log(`job ${job.id}: lease revoked while streaming, abandoning`);
        }
      } finally {
        flushing = false;
      }
    };
    const flushTimer = setInterval(() => {
      flush().catch(() => {});
    }, 500);

    const renewTimer = setInterval(() => {
      if (!leaseAlive) return;
      this.client.renew(job.id, lease.id, this.leaseTtlMs).catch((error) => {
        if (error.status === 409) {
          leaseAlive = false;
          this.log(`job ${job.id}: lease lost (${error.code}), killing agent`);
          for (const child of spawned) killTree(child);
        }
      });
    }, Math.max(1000, Math.floor(this.leaseTtlMs / 3)));

    let outcome = null;
    try {
      outcome = await executeJob({
        spec: job.spec,
        jobId: job.id,
        workRoot: this.config.workRoot,
        artifactsDir,
        agentCommand: this.config.agents[job.spec.agent],
        onEvent: (event) => {
          buffer.push(event);
          if (buffer.length >= 100) flush().catch(() => {});
        },
        onSpawn: (child) => {
          spawned.add(child);
          this.children.add(child);
        },
        onWorkspace: (workspace) => this.log(`job ${job.id}: workspace ${workspace.path}`),
      });
    } catch (error) {
      outcome = {
        status: 'failure',
        exitCode: null,
        summary: `worker error: ${error.message}`.slice(0, 2000),
        artifacts: [],
        diffstat: '',
        timedOut: false,
        async cleanup() {},
      };
    } finally {
      clearInterval(renewTimer);
      clearInterval(flushTimer);
      for (const child of spawned) this.children.delete(child);
    }

    await flush();

    if (leaseAlive) {
      try {
        await this.client.complete(job.id, {
          leaseId: lease.id,
          status: outcome.status,
          exitCode: outcome.exitCode,
          summary: outcome.summary,
          artifacts: outcome.artifacts,
          diffstat: outcome.diffstat,
        });
      } catch (error) {
        this.log(`job ${job.id}: complete rejected (${error.code || error.message})`);
      }
    }

    await outcome.cleanup({ keep: this.config.keepWorktrees }).catch(() => {});
    this.inflight.delete(job.id);
    this.log(`job ${job.id}: ${outcome.status} (${outcome.summary})`);
  }

  async stop() {
    this.running = false;
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    for (const child of this.children) killTree(child);
    await this.loopPromise?.catch(() => {});
    while (this.inflight.size > 0) await sleep(100);
  }
}

export async function startWorker(config) {
  const worker = new Worker(config);
  await worker.start();
  return worker;
}

export function readConfigFile(file) {
  const raw = fs.readFileSync(file, 'utf8');
  return JSON.parse(raw);
}
