import {
  PROTOCOL_VERSION,
  ProtocolError,
  TERMINAL_STATES,
  hashToken,
  newId,
  safeEqual,
  stableHash,
} from '../../../packages/protocol/src/index.mjs';

const MAX_EVENTS_PER_JOB = 5000;

function publicJob(job) {
  return {
    id: job.id,
    state: job.state,
    spec: job.spec,
    attempts: job.attempts,
    maxAttempts: job.spec.maxAttempts,
    lease: job.lease ? { id: job.lease.id, workerId: job.lease.workerId, expiresAt: job.lease.expiresAt } : null,
    result: job.result,
    eventCount: job.events.length,
    createdAt: job.createdAt,
    updatedAt: job.updatedAt,
  };
}

function publicWorker(worker) {
  return {
    id: worker.id,
    name: worker.name,
    platform: worker.platform,
    agents: worker.agents,
    slots: worker.slots,
    labels: worker.labels,
    inflight: worker.inflight,
    online: worker.online,
    lastSeen: worker.lastSeen,
  };
}

export class Engine {
  constructor({ journal, leaseTtlMs = 60_000, workerTtlMs = 90_000, now = () => Date.now() } = {}) {
    this.journal = journal;
    this.leaseTtlMs = leaseTtlMs;
    this.workerTtlMs = workerTtlMs;
    this.now = now;
    this.workers = new Map();
    this.jobs = new Map();
    this.idem = new Map();
    this.waiters = [];
    this.sweeper = null;
    this.metrics = { requeued: 0, deadLetter: 0, completed: 0, expiredWorkers: 0 };
  }

  static boot({ journal, ...options }) {
    const engine = new Engine({ journal, ...options });
    const records = journal.open();
    for (const record of records) engine.apply(record.op, record.data);
    engine.reconcile();
    return engine;
  }

  apply(op, data) {
    switch (op) {
      case 'snapshot': {
        for (const worker of data.workers || []) {
          this.workers.set(worker.id, { ...worker, online: false, lastSeen: 0, inflight: 0 });
        }
        for (const job of data.jobs || []) {
          job.events = job.events || [];
          this.jobs.set(job.id, job);
          if (job.spec && job.spec.idemKey) this.idem.set(job.spec.idemKey, job.id);
        }
        break;
      }
      case 'worker.register': {
        this.workers.set(data.id, {
          ...data,
          online: false,
          lastSeen: 0,
          inflight: 0,
        });
        break;
      }
      case 'job.create': {
        this.jobs.set(data.id, data);
        if (data.spec.idemKey) this.idem.set(data.spec.idemKey, data.id);
        break;
      }
      case 'job.lease': {
        const job = this.jobs.get(data.jobId);
        if (!job) break;
        job.state = 'leased';
        job.attempts = data.attempts;
        job.leaseSeq = data.leaseSeq;
        job.lease = { id: data.leaseId, workerId: data.workerId, expiresAt: data.expiresAt };
        job.updatedAt = data.at;
        break;
      }
      case 'job.renew': {
        const job = this.jobs.get(data.jobId);
        if (job && job.lease && job.lease.id === data.leaseId) {
          job.lease.expiresAt = data.expiresAt;
          job.updatedAt = data.at;
        }
        break;
      }
      case 'job.event': {
        const job = this.jobs.get(data.jobId);
        if (!job) break;
        for (const event of data.events) {
          job.events.push({ ...event, seq: job.events.length + 1 });
          if (job.events.length > MAX_EVENTS_PER_JOB) job.events.shift();
        }
        break;
      }
      case 'job.complete': {
        const job = this.jobs.get(data.jobId);
        if (!job) break;
        job.state = data.state;
        job.result = data.result;
        job.lease = null;
        job.updatedAt = data.at;
        break;
      }
      case 'job.requeue': {
        const job = this.jobs.get(data.jobId);
        if (!job) break;
        job.state = 'queued';
        job.lease = null;
        job.updatedAt = data.at;
        break;
      }
      case 'job.dead': {
        const job = this.jobs.get(data.jobId);
        if (!job) break;
        job.state = 'dead';
        job.lease = null;
        job.updatedAt = data.at;
        this.metrics.deadLetter += 1;
        break;
      }
      default:
        break;
    }
  }

  reconcile() {
    const now = this.now();
    for (const job of this.jobs.values()) {
      if (job.state !== 'leased' || !job.lease) continue;
      const worker = this.workers.get(job.lease.workerId);
      if (worker) worker.inflight += 1;
      if (job.lease.expiresAt <= now) this.requeue(job);
    }
  }

  registerWorker(body) {
    const id = newId('w');
    const token = `wk_${newId('t').slice(2)}${newId('t').slice(2)}`;
    const record = {
      id,
      name: body.name,
      platform: body.platform,
      agents: body.agents,
      slots: body.slots,
      labels: body.labels,
      tokenHash: hashToken(token),
      createdAt: new Date(this.now()).toISOString(),
    };
    this.journal.append('worker.register', record);
    this.apply('worker.register', record);
    return {
      workerId: id,
      token,
      protocolVersion: PROTOCOL_VERSION,
      leaseTtlMs: this.leaseTtlMs,
      heartbeatIntervalMs: Math.floor(this.workerTtlMs / 3),
    };
  }

  authenticate(token) {
    if (!token) return null;
    const wanted = hashToken(token);
    for (const worker of this.workers.values()) {
      if (safeEqual(worker.tokenHash, wanted)) return worker;
    }
    return null;
  }

  heartbeat(workerId) {
    const worker = this.workers.get(workerId);
    if (!worker) throw new ProtocolError('WORKER_NOT_FOUND', 'unknown worker', 404);
    worker.lastSeen = this.now();
    worker.online = true;
    return { ok: true, serverTime: new Date(this.now()).toISOString() };
  }

  isAlive(worker) {
    return worker.online && this.now() - worker.lastSeen <= this.workerTtlMs;
  }

  listWorkers() {
    return [...this.workers.values()].map((w) => {
      w.online = this.isAlive(w);
      return publicWorker(w);
    });
  }

  createJob(spec) {
    if (spec.idemKey) {
      const existingId = this.idem.get(spec.idemKey);
      if (existingId) {
        const existing = this.jobs.get(existingId);
        if (existing) return { job: publicJob(existing), deduplicated: true };
      }
    }
    const at = new Date(this.now()).toISOString();
    const job = {
      id: newId('job'),
      state: 'queued',
      spec,
      attempts: 0,
      leaseSeq: 0,
      lease: null,
      result: null,
      events: [],
      createdAt: at,
      updatedAt: at,
    };
    this.journal.append('job.create', job);
    this.apply('job.create', job);
    this.notify();
    return { job: publicJob(job), deduplicated: false };
  }

  matches(worker, job) {
    if (!worker.agents.includes(job.spec.agent)) return false;
    const requires = job.spec.requires || {};
    if (requires.agent && !worker.agents.includes(requires.agent)) return false;
    if (requires.platform && worker.platform !== requires.platform) return false;
    for (const [key, value] of Object.entries(requires.labels || {})) {
      if (worker.labels[key] !== value) return false;
    }
    return true;
  }

  leaseFor(workerId) {
    const worker = this.workers.get(workerId);
    if (!worker || !this.isAlive(worker)) return null;
    if (worker.inflight >= worker.slots) return null;

    let candidate = null;
    for (const job of this.jobs.values()) {
      if (job.state !== 'queued') continue;
      if (!this.matches(worker, job)) continue;
      if (!candidate || job.createdAt < candidate.createdAt || (job.createdAt === candidate.createdAt && job.id < candidate.id)) {
        candidate = job;
      }
    }
    if (!candidate) return null;

    const leaseSeq = candidate.leaseSeq + 1;
    const leaseId = `${candidate.id}#${leaseSeq}`;
    const expiresAt = this.now() + this.leaseTtlMs;
    const at = new Date(this.now()).toISOString();
    this.journal.append('job.lease', {
      jobId: candidate.id,
      leaseId,
      leaseSeq,
      workerId,
      attempts: candidate.attempts + 1,
      expiresAt,
      at,
    });
    this.apply('job.lease', {
      jobId: candidate.id,
      leaseId,
      leaseSeq,
      workerId,
      attempts: candidate.attempts + 1,
      expiresAt,
      at,
    });
    worker.inflight += 1;
    return { job: publicJob(candidate), lease: { id: leaseId, ttlMs: this.leaseTtlMs, expiresAt } };
  }

  waitForJob(workerId, waitMs) {
    const immediate = this.leaseFor(workerId);
    if (immediate) return Promise.resolve(immediate);
    if (!waitMs || waitMs <= 0) return Promise.resolve(null);
    return new Promise((resolve) => {
      const entry = {
        workerId,
        resolve: (value) => {
          clearTimeout(timer);
          resolve(value);
        },
      };
      const timer = setTimeout(() => {
        this.waiters = this.waiters.filter((w) => w !== entry);
        resolve(null);
      }, waitMs);
      this.waiters.push(entry);
    });
  }

  notify() {
    if (this.waiters.length === 0) return;
    const pending = [];
    for (const waiter of this.waiters) {
      const lease = this.leaseFor(waiter.workerId);
      if (lease) waiter.resolve(lease);
      else pending.push(waiter);
    }
    this.waiters = pending;
  }

  requireLease(jobId, leaseId) {
    const job = this.jobs.get(jobId);
    if (!job) throw new ProtocolError('JOB_NOT_FOUND', 'unknown job', 404);
    if (TERMINAL_STATES.has(job.state) && job.lease === null && job.result) {
      return job;
    }
    if (!job.lease || job.lease.id !== leaseId) {
      throw new ProtocolError('LEASE_STALE', 'lease is no longer valid for this job', 409);
    }
    return job;
  }

  renew(jobId, leaseId, ttlMs) {
    const job = this.requireLease(jobId, leaseId);
    if (TERMINAL_STATES.has(job.state)) {
      throw new ProtocolError('JOB_ALREADY_TERMINAL', `job is ${job.state}`, 409);
    }
    const ttl = Math.min(Math.max(ttlMs || this.leaseTtlMs, 1000), 10 * this.leaseTtlMs);
    const expiresAt = this.now() + ttl;
    const at = new Date(this.now()).toISOString();
    this.journal.append('job.renew', { jobId, leaseId, expiresAt, at });
    this.apply('job.renew', { jobId, leaseId, expiresAt, at });
    return { expiresAt, ttlMs: ttl };
  }

  appendEvents(jobId, leaseId, events) {
    const job = this.jobs.get(jobId);
    if (!job) throw new ProtocolError('JOB_NOT_FOUND', 'unknown job', 404);
    if (TERMINAL_STATES.has(job.state)) {
      throw new ProtocolError('JOB_ALREADY_TERMINAL', `job is ${job.state}`, 409);
    }
    if (!job.lease || job.lease.id !== leaseId) {
      throw new ProtocolError('LEASE_STALE', 'lease is no longer valid for this job', 409);
    }
    const at = new Date(this.now()).toISOString();
    this.journal.append('job.event', { jobId, leaseId, at, events });
    this.apply('job.event', { jobId, events });
    return { accepted: events.length, total: job.events.length };
  }

  complete(jobId, payload) {
    const job = this.jobs.get(jobId);
    if (!job) throw new ProtocolError('JOB_NOT_FOUND', 'unknown job', 404);

    const resultHash = stableHash({
      status: payload.status,
      exitCode: payload.exitCode,
      summary: payload.summary,
      diffstat: payload.diffstat,
      artifacts: payload.artifacts,
    });

    if (TERMINAL_STATES.has(job.state)) {
      if (job.result && job.result.resultHash === resultHash) {
        return { job: publicJob(job), idempotent: true };
      }
      throw new ProtocolError('JOB_ALREADY_TERMINAL', `job already ${job.state}`, 409);
    }
    if (!job.lease || job.lease.id !== payload.leaseId) {
      throw new ProtocolError('LEASE_STALE', 'lease is no longer valid for this job', 409);
    }

    const at = new Date(this.now()).toISOString();
    const leaseWorkerId = job.lease.workerId;
    const state = payload.status === 'success' ? 'succeeded' : payload.status === 'canceled' ? 'canceled' : 'failed';
    const result = {
      status: payload.status,
      exitCode: payload.exitCode,
      summary: payload.summary,
      diffstat: payload.diffstat,
      artifacts: payload.artifacts,
      completedAt: at,
      workerId: leaseWorkerId,
      attempt: job.attempts,
      resultHash,
    };
    this.journal.append('job.complete', { jobId, state, result, at });
    this.apply('job.complete', { jobId, state, result, at });

    const worker = this.workers.get(leaseWorkerId);
    if (worker && worker.inflight > 0) worker.inflight -= 1;
    this.metrics.completed += 1;
    this.notify();
    return { job: publicJob(job), idempotent: false };
  }

  requeue(job) {
    const at = new Date(this.now()).toISOString();
    const worker = job.lease ? this.workers.get(job.lease.workerId) : null;
    if (worker && worker.inflight > 0) worker.inflight -= 1;

    if (job.attempts >= job.spec.maxAttempts) {
      this.journal.append('job.dead', { jobId: job.id, at, reason: 'lease expired and attempts exhausted' });
      this.apply('job.dead', { jobId: job.id, at });
      return;
    }
    this.journal.append('job.requeue', { jobId: job.id, at, reason: 'lease expired' });
    this.apply('job.requeue', { jobId: job.id, at });
    this.metrics.requeued += 1;
  }

  cancel(jobId) {
    const job = this.jobs.get(jobId);
    if (!job) throw new ProtocolError('JOB_NOT_FOUND', 'unknown job', 404);
    if (TERMINAL_STATES.has(job.state)) {
      throw new ProtocolError('JOB_ALREADY_TERMINAL', `job already ${job.state}`, 409);
    }
    const at = new Date(this.now()).toISOString();
    const result = {
      status: 'canceled',
      exitCode: null,
      summary: 'canceled by operator',
      diffstat: '',
      artifacts: [],
      completedAt: at,
      workerId: job.lease ? job.lease.workerId : null,
      attempt: job.attempts,
      resultHash: stableHash({ status: 'canceled', at }),
    };
    if (job.lease) {
      const worker = this.workers.get(job.lease.workerId);
      if (worker && worker.inflight > 0) worker.inflight -= 1;
    }
    this.journal.append('job.complete', { jobId, state: 'canceled', result, at });
    this.apply('job.complete', { jobId, state: 'canceled', result, at });
    return { job: publicJob(job) };
  }

  sweep() {
    const now = this.now();
    for (const worker of this.workers.values()) {
      const alive = this.isAlive(worker);
      if (!alive && worker.online) {
        worker.online = false;
        this.metrics.expiredWorkers += 1;
      }
    }
    for (const job of [...this.jobs.values()]) {
      if (job.state !== 'leased' || !job.lease) continue;
      if (job.lease.expiresAt <= now) this.requeue(job);
    }
    this.notify();
  }

  startSweeper(intervalMs = 1000) {
    if (this.sweeper) return;
    this.sweeper = setInterval(() => {
      try {
        this.sweep();
      } catch {
        /* keep the sweeper alive */
      }
    }, intervalMs);
    this.sweeper.unref?.();
  }

  stop() {
    if (this.sweeper) {
      clearInterval(this.sweeper);
      this.sweeper = null;
    }
    for (const waiter of this.waiters) waiter.resolve(null);
    this.waiters = [];
  }

  snapshot() {
    return this.journal.compact({
      workers: [...this.workers.values()].map(({ online, lastSeen, inflight, ...rest }) => rest),
      jobs: [...this.jobs.values()],
    });
  }

  getJob(jobId) {
    const job = this.jobs.get(jobId);
    if (!job) throw new ProtocolError('JOB_NOT_FOUND', 'unknown job', 404);
    return publicJob(job);
  }

  jobEvents(jobId, after = 0) {
    const job = this.jobs.get(jobId);
    if (!job) throw new ProtocolError('JOB_NOT_FOUND', 'unknown job', 404);
    return job.events.filter((e) => e.seq > after);
  }

  listJobs({ state, limit = 50 } = {}) {
    let items = [...this.jobs.values()];
    if (state) items = items.filter((j) => j.state === state);
    items.sort((a, b) => (a.createdAt < b.createdAt ? 1 : -1));
    return items.slice(0, Math.min(limit, 200)).map(publicJob);
  }

  metricsText() {
    const byState = {};
    for (const job of this.jobs.values()) byState[job.state] = (byState[job.state] || 0) + 1;
    const workers = [...this.workers.values()];
    const online = workers.filter((w) => this.isAlive(w)).length;
    const active = workers.reduce((sum, w) => sum + w.inflight, 0);
    const lines = [
      '# HELP vkf_jobs Number of jobs by state.',
      '# TYPE vkf_jobs gauge',
      ...Object.entries(byState).map(([state, count]) => `vkf_jobs{state="${state}"} ${count}`),
      '# HELP vkf_workers Number of registered workers by availability.',
      '# TYPE vkf_workers gauge',
      `vkf_workers{status="online"} ${online}`,
      `vkf_workers{status="offline"} ${workers.length - online}`,
      '# HELP vkf_active_leases Number of leases currently held by workers.',
      '# TYPE vkf_active_leases gauge',
      `vkf_active_leases ${active}`,
      '# HELP vkf_requeued_total Jobs returned to the queue after a lease expired.',
      '# TYPE vkf_requeued_total counter',
      `vkf_requeued_total ${this.metrics.requeued}`,
      '# HELP vkf_dead_letter_total Jobs that exhausted all attempts.',
      '# TYPE vkf_dead_letter_total counter',
      `vkf_dead_letter_total ${this.metrics.deadLetter}`,
      '# HELP vkf_completed_total Jobs completed by a worker.',
      '# TYPE vkf_completed_total counter',
      `vkf_completed_total ${this.metrics.completed}`,
    ];
    return lines.join('\n') + '\n';
  }
}
