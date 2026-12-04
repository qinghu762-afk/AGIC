import { spawn, spawnSync } from 'node:child_process';
import crypto from 'node:crypto';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';

const MAX_CAPTURE_BYTES = 8 * 1024 * 1024;
const MAX_PATCH_BYTES = 20 * 1024 * 1024;

function runCapture(cmd, args, { cwd, env, timeoutMs = 120000 } = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(cmd, args, { cwd, env: env || process.env, windowsHide: true });
    let stdout = '';
    let stderr = '';
    const timer = setTimeout(() => killTree(child), timeoutMs);
    child.stdout.on('data', (chunk) => {
      if (stdout.length < MAX_CAPTURE_BYTES) stdout += chunk.toString('utf8');
    });
    child.stderr.on('data', (chunk) => {
      if (stderr.length < MAX_CAPTURE_BYTES) stderr += chunk.toString('utf8');
    });
    child.on('error', (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on('close', (code) => {
      clearTimeout(timer);
      resolve({ code, stdout, stderr });
    });
  });
}

async function git(args, { cwd, allowFail = false, timeoutMs } = {}) {
  const result = await runCapture('git', args, { cwd, timeoutMs });
  if (result.code !== 0 && !allowFail) {
    throw new Error(`git ${args.join(' ')} failed (exit ${result.code}): ${result.stderr.trim() || result.stdout.trim()}`);
  }
  return result;
}

export function killTree(child, signal = 'SIGKILL') {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  if (process.platform === 'win32') {
    spawnSync('taskkill', ['/pid', String(child.pid), '/T', '/F'], { stdio: 'ignore', windowsHide: true });
    return;
  }
  try {
    process.kill(-child.pid, signal);
  } catch {
    try {
      child.kill(signal);
    } catch {
      /* process already gone */
    }
  }
}

function lineEmitter(emit) {
  const buffers = { stdout: '', stderr: '' };
  const push = (stream, text) => {
    buffers[stream] += text;
    const parts = buffers[stream].split('\n');
    buffers[stream] = parts.pop() ?? '';
    for (const line of parts) {
      if (line.length) emit({ stream, level: stream === 'stderr' ? 'warn' : 'info', message: line.slice(0, 4000) });
    }
  };
  push.flush = () => {
    for (const stream of ['stdout', 'stderr']) {
      const rest = buffers[stream].trim();
      if (rest) emit({ stream, level: stream === 'stderr' ? 'warn' : 'info', message: rest.slice(0, 4000) });
      buffers[stream] = '';
    }
  };
  return push;
}

export async function prepareWorkspace({ repo, jobId, workRoot }) {
  const worktree = path.join(workRoot, jobId);
  await fsp.mkdir(workRoot, { recursive: true });
  await fsp.rm(worktree, { recursive: true, force: true });

  let gitRoot;
  if (repo.url) {
    const key = crypto.createHash('sha1').update(repo.url).digest('hex').slice(0, 12);
    gitRoot = path.join(workRoot, '.repos', key);
    if (!fs.existsSync(path.join(gitRoot, 'HEAD'))) {
      await fsp.mkdir(path.dirname(gitRoot), { recursive: true });
      await git(['clone', '--bare', repo.url, gitRoot], { timeoutMs: 600000 });
    } else {
      await git(['-C', gitRoot, 'fetch', '--all', '--prune'], { allowFail: true, timeoutMs: 600000 });
    }
  } else {
    gitRoot = path.resolve(repo.path);
    const head = await git(['-C', gitRoot, 'rev-parse', '--verify', 'HEAD'], { allowFail: true });
    if (head.code !== 0) throw new Error(`repository ${gitRoot} has no commits`);
  }

  await git(['-C', gitRoot, 'worktree', 'add', '--detach', worktree, repo.ref || 'HEAD']);
  return { path: worktree, gitRoot };
}

export async function collectArtifacts({ workspace, artifactsDir }) {
  await fsp.mkdir(artifactsDir, { recursive: true });
  await git(['-C', workspace, 'add', '-A'], { allowFail: true });

  const diffstat = await git(['-C', workspace, 'diff', '--cached', '--stat'], { allowFail: true });
  const nameStatus = await git(['-C', workspace, 'diff', '--cached', '--name-status'], { allowFail: true });
  const patch = await git(['-C', workspace, 'diff', '--cached', '--binary'], { allowFail: true });

  const patchText = patch.stdout.length > MAX_PATCH_BYTES ? patch.stdout.slice(0, MAX_PATCH_BYTES) : patch.stdout;
  const files = {
    'diffstat.txt': diffstat.stdout,
    'name-status.txt': nameStatus.stdout,
    'changes.patch': patchText,
  };

  const artifacts = [];
  for (const [name, content] of Object.entries(files)) {
    const target = path.join(artifactsDir, name);
    await fsp.writeFile(target, content, 'utf8');
    artifacts.push({ name, path: target, size: Buffer.byteLength(content) });
  }
  return { artifacts, diffstat: diffstat.stdout.trim() };
}

export async function executeJob({ spec, jobId, workRoot, artifactsDir, agentCommand, onEvent, onSpawn, onWorkspace }) {
  if (!Array.isArray(agentCommand) || agentCommand.length === 0 || typeof agentCommand[0] !== 'string') {
    throw new Error(`agent "${spec.agent}" has no command template configured on this worker`);
  }

  const workspace = await prepareWorkspace({ repo: spec.repo, jobId, workRoot });
  onWorkspace?.(workspace);
  await fsp.mkdir(artifactsDir, { recursive: true });
  await fsp.writeFile(path.join(artifactsDir, 'prompt.md'), spec.prompt, 'utf8');

  const child = spawn(agentCommand[0], agentCommand.slice(1), {
    cwd: workspace.path,
    env: { ...process.env, VKF_JOB_ID: jobId, VKF_WORKSPACE: workspace.path },
    detached: process.platform !== 'win32',
    windowsHide: true,
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  onSpawn?.(child);

  const emit = lineEmitter(onEvent);
  child.stdout.on('data', (chunk) => emit('stdout', chunk.toString('utf8')));
  child.stderr.on('data', (chunk) => emit('stderr', chunk.toString('utf8')));
  child.stdin.end(spec.prompt, 'utf8');

  let timedOut = false;
  const timer = setTimeout(() => {
    timedOut = true;
    onEvent({ stream: 'stderr', level: 'error', message: `agent exceeded timeout of ${spec.timeoutMs}ms, killing process tree` });
    killTree(child);
  }, spec.timeoutMs);

  const exitCode = await new Promise((resolve) => {
    let settled = false;
    const finish = (value) => {
      if (settled) return;
      settled = true;
      resolve(value);
    };
    child.on('close', (code, signal) => finish(code === null ? (signal ? 137 : -1) : code));
    child.on('error', (error) => {
      onEvent({ stream: 'stderr', level: 'error', message: `failed to spawn agent: ${error.message}` });
      finish(-1);
    });
  });
  clearTimeout(timer);
  emit.flush();

  const collected = await collectArtifacts({ workspace: workspace.path, artifactsDir });
  const status = timedOut ? 'failure' : exitCode === 0 ? 'success' : 'failure';
  const summary = timedOut
    ? `timed out after ${spec.timeoutMs}ms`
    : exitCode === 0
      ? 'agent exited successfully'
      : `agent exited with code ${exitCode}`;

  return {
    status,
    exitCode,
    summary,
    artifacts: collected.artifacts,
    diffstat: collected.diffstat,
    workspace: workspace.path,
    timedOut,
    async cleanup({ keep = false } = {}) {
      if (keep) return;
      await git(['-C', workspace.gitRoot, 'worktree', 'remove', '--force', workspace.path], { allowFail: true });
      await fsp.rm(workspace.path, { recursive: true, force: true });
    },
  };
}
