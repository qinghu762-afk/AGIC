import crypto from 'node:crypto';

export const PROTOCOL_VERSION = 1;

export const JOB_STATES = ['queued', 'leased', 'succeeded', 'failed', 'canceled', 'dead'];
export const TERMINAL_STATES = new Set(['succeeded', 'failed', 'canceled', 'dead']);

export class ProtocolError extends Error {
  constructor(code, message, status = 400) {
    super(message);
    this.name = 'ProtocolError';
    this.code = code;
    this.status = status;
  }
}

const isObject = (v) => v !== null && typeof v === 'object' && !Array.isArray(v);
const isText = (v) => typeof v === 'string' && v.trim().length > 0;
const isOptionalText = (v) => v === undefined || v === null || typeof v === 'string';
const isInt = (v) => Number.isInteger(v);

export function canonicalJson(value) {
  if (value === undefined) return 'null';
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return '[' + value.map(canonicalJson).join(',') + ']';
  const keys = Object.keys(value).sort();
  return '{' + keys.map((k) => JSON.stringify(k) + ':' + canonicalJson(value[k])).join(',') + '}';
}

export function stableHash(value) {
  return crypto.createHash('sha256').update(canonicalJson(value)).digest('hex');
}

export function hashToken(token) {
  return crypto.createHash('sha256').update(String(token)).digest('hex');
}

export function safeEqual(a, b) {
  const left = Buffer.from(String(a));
  const right = Buffer.from(String(b));
  if (left.length !== right.length) return false;
  return crypto.timingSafeEqual(left, right);
}

export function newId(prefix) {
  return `${prefix}_${crypto.randomUUID().replace(/-/g, '').slice(0, 20)}`;
}

export function normalizeRegister(input) {
  if (!isObject(input)) throw new ProtocolError('INVALID_REGISTER', 'body must be an object');
  const name = isText(input.name) ? input.name.trim() : null;
  if (!name) throw new ProtocolError('INVALID_REGISTER', 'name is required');
  const platform = isText(input.platform) ? input.platform.trim() : 'unknown';
  const agents = Array.isArray(input.agents) ? input.agents.filter(isText).map((a) => a.trim()) : [];
  if (agents.length === 0) throw new ProtocolError('INVALID_REGISTER', 'agents must list at least one agent profile');
  const slots = input.slots === undefined ? 1 : input.slots;
  if (!isInt(slots) || slots < 1 || slots > 32) throw new ProtocolError('INVALID_REGISTER', 'slots must be an integer in 1..32');
  const labels = input.labels === undefined ? {} : input.labels;
  if (!isObject(labels)) throw new ProtocolError('INVALID_REGISTER', 'labels must be an object');
  for (const [k, v] of Object.entries(labels)) {
    if (typeof v !== 'string') throw new ProtocolError('INVALID_REGISTER', `label ${k} must be a string`);
  }
  return { name, platform, agents, slots, labels };
}

export function normalizeJobSpec(input) {
  if (!isObject(input)) throw new ProtocolError('INVALID_SPEC', 'job spec must be an object');

  const repo = input.repo;
  if (!isObject(repo)) throw new ProtocolError('INVALID_REPO', 'repo is required');
  const hasUrl = isText(repo.url);
  const hasPath = isText(repo.path);
  if (hasUrl === hasPath) throw new ProtocolError('INVALID_REPO', 'exactly one of repo.url or repo.path is required');
  if (!isOptionalText(repo.ref)) throw new ProtocolError('INVALID_REPO', 'repo.ref must be a string');

  if (!isText(input.agent)) throw new ProtocolError('INVALID_AGENT', 'agent is required');
  if (typeof input.prompt !== 'string') throw new ProtocolError('INVALID_PROMPT', 'prompt must be a string');

  const timeoutMs = input.timeoutMs === undefined ? 30 * 60 * 1000 : input.timeoutMs;
  if (!isInt(timeoutMs) || timeoutMs < 1000 || timeoutMs > 24 * 3600 * 1000) {
    throw new ProtocolError('INVALID_TIMEOUT', 'timeoutMs must be an integer in 1000..86400000');
  }

  const maxAttempts = input.maxAttempts === undefined ? 3 : input.maxAttempts;
  if (!isInt(maxAttempts) || maxAttempts < 1 || maxAttempts > 10) {
    throw new ProtocolError('INVALID_ATTEMPTS', 'maxAttempts must be an integer in 1..10');
  }

  const requires = input.requires === undefined ? {} : input.requires;
  if (!isObject(requires)) throw new ProtocolError('INVALID_REQUIRES', 'requires must be an object');
  if (requires.platform !== undefined && !isText(requires.platform)) {
    throw new ProtocolError('INVALID_REQUIRES', 'requires.platform must be a string');
  }
  if (requires.agent !== undefined && !isText(requires.agent)) {
    throw new ProtocolError('INVALID_REQUIRES', 'requires.agent must be a string');
  }
  if (requires.labels !== undefined && !isObject(requires.labels)) {
    throw new ProtocolError('INVALID_REQUIRES', 'requires.labels must be an object');
  }

  const metadata = input.metadata === undefined ? {} : input.metadata;
  if (!isObject(metadata)) throw new ProtocolError('INVALID_METADATA', 'metadata must be an object');

  if (input.idemKey !== undefined && !isText(input.idemKey)) {
    throw new ProtocolError('INVALID_IDEM_KEY', 'idemKey must be a non-empty string');
  }

  return {
    repo: { url: hasUrl ? repo.url.trim() : null, path: hasPath ? repo.path.trim() : null, ref: repo.ref ? repo.ref.trim() : null },
    agent: input.agent.trim(),
    prompt: input.prompt,
    timeoutMs,
    maxAttempts,
    requires: {
      agent: requires.agent ? requires.agent.trim() : null,
      platform: requires.platform ? requires.platform.trim() : null,
      labels: requires.labels ? { ...requires.labels } : {},
    },
    metadata: { ...metadata },
    idemKey: input.idemKey === undefined ? null : input.idemKey.trim(),
  };
}

export function normalizeComplete(input) {
  if (!isObject(input)) throw new ProtocolError('INVALID_COMPLETE', 'body must be an object');
  if (!isText(input.leaseId)) throw new ProtocolError('INVALID_COMPLETE', 'leaseId is required');
  const status = input.status;
  if (status !== 'success' && status !== 'failure' && status !== 'canceled') {
    throw new ProtocolError('INVALID_COMPLETE', 'status must be success, failure or canceled');
  }
  const exitCode = input.exitCode === undefined || input.exitCode === null ? null : input.exitCode;
  if (exitCode !== null && !isInt(exitCode)) throw new ProtocolError('INVALID_COMPLETE', 'exitCode must be an integer');
  const summary = input.summary === undefined ? '' : input.summary;
  if (typeof summary !== 'string') throw new ProtocolError('INVALID_COMPLETE', 'summary must be a string');
  const artifacts = input.artifacts === undefined ? [] : input.artifacts;
  if (!Array.isArray(artifacts)) throw new ProtocolError('INVALID_COMPLETE', 'artifacts must be an array');
  for (const a of artifacts) {
    if (!isObject(a) || !isText(a.name)) throw new ProtocolError('INVALID_COMPLETE', 'each artifact needs a name');
  }
  const diffstat = input.diffstat === undefined ? '' : input.diffstat;
  if (typeof diffstat !== 'string') throw new ProtocolError('INVALID_COMPLETE', 'diffstat must be a string');
  return { leaseId: input.leaseId, status, exitCode, summary, artifacts, diffstat };
}

export function normalizeEvents(input) {
  if (!isObject(input)) throw new ProtocolError('INVALID_EVENTS', 'body must be an object');
  if (!isText(input.leaseId)) throw new ProtocolError('INVALID_EVENTS', 'leaseId is required');
  const events = input.events;
  if (!Array.isArray(events)) throw new ProtocolError('INVALID_EVENTS', 'events must be an array');
  if (events.length > 500) throw new ProtocolError('INVALID_EVENTS', 'at most 500 events per batch');
  return {
    leaseId: input.leaseId,
    events: events.map((e) => {
      if (!isObject(e)) throw new ProtocolError('INVALID_EVENTS', 'each event must be an object');
      const level = e.level === undefined ? 'info' : e.level;
      if (!['debug', 'info', 'warn', 'error'].includes(level)) {
        throw new ProtocolError('INVALID_EVENTS', 'level must be debug, info, warn or error');
      }
      const message = typeof e.message === 'string' ? e.message.slice(0, 8000) : '';
      const stream = e.stream === 'stderr' ? 'stderr' : 'stdout';
      return { level, stream, message, at: e.at || new Date().toISOString() };
    }),
  };
}
