// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

/**
 * lib/python.js — CPython discovery and subprocess invocation primitives for the
 * pypaimon runtime (the Host half of the bundle).
 *
 * Plain ESM with `node:` builtins only. Nothing here knows about Cordis/DSH; every
 * function is unit-testable from a plain `node` process.
 *
 * Responsibilities:
 *  - ordered interpreter candidate resolution (config → PATH → known fallbacks);
 *  - verification of a candidate by actually running it (`<py> -c "import sys; ..."`);
 *  - bounded child-process execution with timeout/abort, process-group kill, capped
 *    stdout capture and byte-capped stderr/log tails;
 *  - byte-tail helpers used by the install job (32 KiB pip log) and runner stderr (8 KiB).
 */

import { spawn } from 'node:child_process';
import { accessSync, constants as fsConstants, statSync } from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import process from 'node:process';

export const IS_WINDOWS = process.platform === 'win32';

/** Hard-coded last-resort interpreter locations, in contract order. */
export const FALLBACK_PYTHON_CANDIDATES = Object.freeze([
  '/opt/homebrew/bin/python3.11',
  '/usr/local/bin/python3',
  '/usr/bin/python3',
]);

/** Directory inside a venv that holds executables. */
export const VENV_BIN_DIR = IS_WINDOWS ? 'Scripts' : 'bin';
const VENV_PYTHON_NAME = IS_WINDOWS ? 'python.exe' : 'python';
const VENV_PIP_NAME = IS_WINDOWS ? 'pip.exe' : 'pip';

/** Default bound for probing one interpreter, in milliseconds. */
export const PROBE_TIMEOUT_MS = 2000;

/** `<venvDir>/bin/python` on POSIX, `<venvDir>/Scripts/python.exe` on Windows. */
export function venvPythonPath(venvDir) {
  return path.join(venvDir, VENV_BIN_DIR, VENV_PYTHON_NAME);
}

/** `<venvDir>/bin/pip` on POSIX, `<venvDir>/Scripts/pip.exe` on Windows. */
export function venvPipPath(venvDir) {
  return path.join(venvDir, VENV_BIN_DIR, VENV_PIP_NAME);
}

/**
 * Expand a leading `~` (or `~/`) to the current user's home directory.
 *
 * @param {string} value
 * @returns {string}
 */
export function expandUserPath(value) {
  if (typeof value !== 'string') return '';
  if (value === '~') return os.homedir();
  if (value.startsWith('~/') || value.startsWith('~\\')) {
    return path.join(os.homedir(), value.slice(2));
  }
  return value;
}

/**
 * True when `file` is a regular file the current user may execute.
 *
 * @param {string} file
 * @returns {boolean}
 */
export function isExecutableFile(file) {
  if (typeof file !== 'string' || file.length === 0) return false;
  try {
    if (!statSync(file).isFile()) return false;
    accessSync(file, IS_WINDOWS ? fsConstants.F_OK : fsConstants.X_OK);
    return true;
  } catch {
    return false;
  }
}

/**
 * Environment used for every Python subprocess. Inherits the host environment
 * (desktop-app PATHs can be minimal, so callers must not drop PATH) and forces
 * unbuffered UTF-8 I/O so the runner protocol is not garbled.
 *
 * @param {Record<string, string|undefined>} [extra]
 * @param {Record<string, string|undefined>} [baseEnv]
 * @returns {Record<string, string|undefined>}
 */
export function pythonProcessEnv(extra = {}, baseEnv = process.env) {
  return {
    ...baseEnv,
    PYTHONUNBUFFERED: '1',
    PYTHONIOENCODING: 'utf-8',
    PYTHONDONTWRITEBYTECODE: '1',
    ...extra,
  };
}

/**
 * Environment used for pip runs: same as pythonProcessEnv plus pip non-interactive
 * switches (the contract already passes the flags explicitly; this is belt and braces).
 *
 * @param {Record<string, string|undefined>} [extra]
 * @param {Record<string, string|undefined>} [baseEnv]
 */
export function pipProcessEnv(extra = {}, baseEnv = process.env) {
  return pythonProcessEnv(
    {
      PIP_DISABLE_PIP_VERSION_CHECK: '1',
      PIP_NO_INPUT: '1',
      PIP_NO_COLOR: '1',
      ...extra,
    },
    baseEnv,
  );
}

/** @param {string} value */
function lookupOnPath(value, env) {
  const pathValue = typeof env.PATH === 'string' ? env.PATH : '';
  const dirs = pathValue
    .split(path.delimiter)
    .map((entry) => entry.trim())
    .filter(Boolean);
  const names = IS_WINDOWS && !value.toLowerCase().endsWith('.exe') ? [value, `${value}.exe`] : [value];
  for (const name of names) {
    for (const dir of dirs) {
      const full = path.join(path.isAbsolute(dir) ? dir : path.resolve(dir), name);
      if (isExecutableFile(full)) return full;
    }
  }
  return null;
}

/**
 * Resolve a configured interpreter value to something spawnable: absolute paths and
 * paths containing a separator are resolved against the CWD; bare names are looked up
 * on PATH so Status can report a concrete path.
 */
function resolveCommandLikePath(value, env) {
  const expanded = expandUserPath(value);
  if (path.isAbsolute(expanded)) return path.normalize(expanded);
  const hasSeparator = expanded.includes('/') || expanded.includes('\\');
  if (hasSeparator) return path.resolve(expanded);
  return lookupOnPath(expanded, env) || expanded;
}

/**
 * Build the ordered, de-duplicated interpreter candidate list:
 * config.pythonPath → PATH entries (`python3` first, then `python`) → known fallbacks.
 *
 * Candidates are only *listed* here; each one must still be verified with probePython().
 *
 * @param {{ pythonPath?: string|null, env?: Record<string,string|undefined> }} [options]
 * @returns {{ path: string, source: 'config'|'path'|'fallback' }[]}
 */
export function resolvePythonCandidates({ pythonPath = null, env = process.env } = {}) {
  /** @type {{path:string, source:'config'|'path'|'fallback'}[]} */
  const candidates = [];
  const seen = new Set();
  const push = (candidatePath, source) => {
    if (!candidatePath) return;
    const key = IS_WINDOWS ? candidatePath.toLowerCase() : candidatePath;
    if (seen.has(key)) return;
    seen.add(key);
    candidates.push({ path: candidatePath, source });
  };

  if (typeof pythonPath === 'string' && pythonPath.trim()) {
    push(resolveCommandLikePath(pythonPath.trim(), env), 'config');
  }

  const pathValue = typeof env.PATH === 'string' ? env.PATH : '';
  const dirs = pathValue
    .split(path.delimiter)
    .map((entry) => entry.trim())
    .filter(Boolean);
  const names = IS_WINDOWS ? ['python3.exe', 'python.exe', 'python3', 'python'] : ['python3', 'python'];
  for (const name of names) {
    for (const dir of dirs) {
      const full = path.join(path.isAbsolute(dir) ? dir : path.resolve(dir), name);
      if (isExecutableFile(full)) push(full, 'path');
    }
  }

  for (const fallback of FALLBACK_PYTHON_CANDIDATES) {
    if (isExecutableFile(fallback)) push(fallback, 'fallback');
  }

  return candidates;
}

/**
 * Byte-capped FIFO tail buffer. Bytes older than the cap are dropped from the front.
 *
 * @param {number} maxBytes
 */
export function createByteTail(maxBytes) {
  const limit = Math.max(0, Math.floor(Number(maxBytes) || 0));
  /** @type {Buffer[]} */
  let chunks = [];
  let bytes = 0;
  let overflow = false;

  const trim = () => {
    while (bytes > limit && chunks.length > 1) {
      const first = chunks[0];
      const excess = bytes - limit;
      if (first.length <= excess) {
        chunks.shift();
        bytes -= first.length;
      } else {
        chunks[0] = first.subarray(excess);
        bytes -= excess;
      }
    }
    if (bytes > limit && chunks.length === 1) {
      const only = chunks[0];
      chunks[0] = only.subarray(only.length - limit);
      bytes = limit;
    }
  };

  return {
    /** @param {Buffer|string|Uint8Array} chunk */
    push(chunk) {
      const buf = Buffer.isBuffer(chunk)
        ? chunk
        : chunk instanceof Uint8Array
          ? Buffer.from(chunk)
          : Buffer.from(String(chunk), 'utf8');
      if (buf.length === 0) return;
      chunks.push(buf);
      bytes += buf.length;
      if (bytes > limit) {
        overflow = true;
        trim();
      }
    },
    /** @returns {string} */
    text() {
      return Buffer.concat(chunks).toString('utf8');
    },
    /** @returns {number} */
    get bytes() {
      return bytes;
    },
    /** @returns {boolean} */
    get overflow() {
      return overflow;
    },
    /** @returns {number} */
    get limit() {
      return limit;
    },
    clear() {
      chunks = [];
      bytes = 0;
      overflow = false;
    },
  };
}

/**
 * Keep the last `maxBytes` bytes of a UTF-8 string.
 *
 * @param {string} text
 * @param {number} [maxBytes]
 * @returns {string}
 */
export function tailUtf8(text, maxBytes = 8192) {
  if (typeof text !== 'string' || text.length === 0) return '';
  const limit = Math.max(0, Math.floor(Number(maxBytes) || 0));
  const buf = Buffer.from(text, 'utf8');
  if (buf.length <= limit) return text;
  return buf.subarray(buf.length - limit).toString('utf8');
}

/**
 * First non-empty line of a text blob, trimmed (used for compact error messages).
 *
 * @param {string} text
 * @param {number} [maxChars]
 * @returns {string}
 */
export function firstLine(text, maxChars = 300) {
  if (typeof text !== 'string') return '';
  for (const raw of text.split(/\r?\n/)) {
    const line = raw.trim();
    if (line) return line.length > maxChars ? `${line.slice(0, maxChars)}…` : line;
  }
  return '';
}

/**
 * Last non-empty line of a text blob, trimmed (used to surface pip's final error).
 *
 * @param {string} text
 * @param {number} [maxChars]
 * @returns {string}
 */
export function lastLine(text, maxChars = 300) {
  if (typeof text !== 'string') return '';
  const lines = text.split(/\r?\n/);
  for (let index = lines.length - 1; index >= 0; index -= 1) {
    const line = lines[index].trim();
    if (line) return line.length > maxChars ? `${line.slice(0, maxChars)}…` : line;
  }
  return '';
}

/**
 * Verify a candidate interpreter by running the contract's probe command.
 *
 * @param {string} candidate
 * @param {{ timeoutMs?: number, env?: Record<string,string|undefined> }} [options]
 * @returns {Promise<{ ok: boolean, version: string|null, error: string|null, raw: string|null }>}
 */
export async function probePython(candidate, { timeoutMs = PROBE_TIMEOUT_MS, env = process.env } = {}) {
  const result = await runProcess({
    command: candidate,
    args: ['-c', 'import sys; print(sys.version)'],
    timeoutMs,
    env: pythonProcessEnv({}, env),
  });

  if (result.spawnError) {
    const code = result.spawnError.code || result.spawnError.message || 'spawn failed';
    return { ok: false, version: null, error: `cannot execute ${candidate} (${code})`, raw: null };
  }
  if (result.timedOut) {
    return { ok: false, version: null, error: `probe timed out after ${timeoutMs}ms`, raw: null };
  }
  if (result.code !== 0) {
    const detail = firstLine(result.stderr);
    return {
      ok: false,
      version: null,
      error: `probe exited with code ${result.code}${detail ? `: ${detail}` : ''}`,
      raw: null,
    };
  }

  const raw = firstLine(result.stdout, 500);
  const match = /^(\d+)\.(\d+)\.(\d+)/.exec(raw);
  if (!match) {
    return {
      ok: false,
      version: null,
      error: raw ? `unexpected sys.version output: ${raw}` : 'probe printed no version',
      raw: raw || null,
    };
  }
  if (Number(match[1]) < 3) {
    return { ok: false, version: null, error: `Python ${raw} is not supported (Python 3 required)`, raw };
  }
  return { ok: true, version: `${match[1]}.${match[2]}.${match[3]}`, error: null, raw };
}

/**
 * Walk the candidate list and return the first interpreter that actually runs.
 *
 * @param {{ pythonPath?: string|null, env?: Record<string,string|undefined>, timeoutMs?: number, exclude?: string[] }} [options]
 * @returns {Promise<{
 *   python: { path: string, version: string, source: 'config'|'path'|'fallback' } | null,
 *   candidates: { path: string, source: string }[],
 *   attempts: { path: string, source: string, ok: boolean, version: string|null, error: string|null }[],
 *   error: string|null
 * }>}
 */
export async function discoverPython({
  pythonPath = null,
  env = process.env,
  timeoutMs = PROBE_TIMEOUT_MS,
  exclude = [],
} = {}) {
  const excludeKeys = new Set(
    (Array.isArray(exclude) ? exclude : []).map((entry) =>
      IS_WINDOWS ? String(entry).toLowerCase() : String(entry),
    ),
  );
  const candidates = resolvePythonCandidates({ pythonPath, env }).filter((candidate) => {
    const key = IS_WINDOWS ? candidate.path.toLowerCase() : candidate.path;
    return !excludeKeys.has(key);
  });

  /** @type {{ path: string, source: string, ok: boolean, version: string|null, error: string|null }[]} */
  const attempts = [];
  for (const candidate of candidates) {
    const probe = await probePython(candidate.path, { timeoutMs, env });
    attempts.push({
      path: candidate.path,
      source: candidate.source,
      ok: probe.ok,
      version: probe.version,
      error: probe.error,
    });
    if (probe.ok) {
      return {
        python: { path: candidate.path, version: probe.version, source: candidate.source },
        candidates,
        attempts,
        error: null,
      };
    }
  }

  const tried = attempts.length ? attempts.map((attempt) => attempt.path).join(', ') : '(no candidates found)';
  return {
    python: null,
    candidates,
    attempts,
    error: `no usable Python 3 interpreter found; tried ${tried}`,
  };
}

/**
 * Kill a child process and, on POSIX, its whole detached process group so pip/pyarrow
 * grandchildren cannot survive as zombies.
 *
 * @param {import('node:child_process').ChildProcess|null|undefined} child
 * @param {NodeJS.Signals|string} [signalName]
 * @returns {boolean} true when a signal was delivered
 */
export function killTree(child, signalName = 'SIGKILL') {
  if (!child || !child.pid) return false;
  if (child.exitCode !== null || child.signalCode !== null) return false;

  if (!IS_WINDOWS) {
    try {
      process.kill(-child.pid, signalName);
      return true;
    } catch {
      // process group may already be gone or was not detached; fall through
    }
  }
  try {
    child.kill(signalName);
    return true;
  } catch {
    return false;
  }
}

/**
 * Run a child process to completion (or failure/timeout/abort) without ever rejecting.
 *
 * The child is spawned detached on POSIX so killTree() can signal the process group.
 * stdin is closed immediately after `input` (the runner protocol reads until EOF).
 * stdout is captured up to `maxStdoutBytes`; stderr keeps only a byte-capped tail.
 *
 * @param {{
 *   command: string,
 *   args?: string[],
 *   input?: string|Buffer|null,
 *   timeoutMs?: number,
 *   signal?: AbortSignal|null,
 *   cwd?: string,
 *   env?: Record<string,string|undefined>,
 *   detached?: boolean,
 *   maxStdoutBytes?: number,
 *   maxStderrBytes?: number,
 *   onSpawn?: ((child: import('node:child_process').ChildProcess) => void)|null,
 *   onStdout?: ((chunk: Buffer) => void)|null,
 *   onStderr?: ((chunk: Buffer) => void)|null,
 * }} [options]
 * @returns {Promise<{
 *   code: number|null,
 *   signal: string|null,
 *   stdout: string,
 *   stderr: string,
 *   stderrBytes: number,
 *   stderrOverflow: boolean,
 *   stdoutOverflow: boolean,
 *   timedOut: boolean,
 *   aborted: boolean,
 *   spawnError: Error|null,
 *   durationMs: number,
 *   pid: number|null,
 * }>}
 */
export function runProcess(options = {}) {
  const {
    command,
    args = [],
    input = null,
    timeoutMs = 0,
    signal = null,
    cwd,
    env = process.env,
    detached = !IS_WINDOWS,
    maxStdoutBytes = 32 * 1024 * 1024,
    maxStderrBytes = 8 * 1024,
    onSpawn = null,
    onStdout = null,
    onStderr = null,
  } = options;

  const startedAt = Date.now();

  return new Promise((resolve) => {
    /** @type {import('node:child_process').ChildProcess|null} */
    let child = null;
    let settled = false;
    let timedOut = false;
    let aborted = false;
    /** @type {Error|null} */
    let spawnError = null;
    let stdoutBytes = 0;
    let stdoutOverflow = false;
    /** @type {Buffer[]} */
    const stdoutChunks = [];
    const stderrTail = createByteTail(maxStderrBytes);
    /** @type {ReturnType<typeof setTimeout>|null} */
    let timeoutTimer = null;
    /** @type {ReturnType<typeof setTimeout>|null} */
    let hardKillTimer = null;
    /** @type {(() => void)|null} */
    let abortListener = null;

    const cleanup = () => {
      if (timeoutTimer) {
        clearTimeout(timeoutTimer);
        timeoutTimer = null;
      }
      if (hardKillTimer) {
        clearTimeout(hardKillTimer);
        hardKillTimer = null;
      }
      if (signal && abortListener) {
        try {
          signal.removeEventListener('abort', abortListener);
        } catch {
          /* ignore */
        }
        abortListener = null;
      }
    };

    /** @param {number|null} code @param {string|null} signalName */
    const finish = (code, signalName) => {
      if (settled) return;
      settled = true;
      cleanup();
      resolve({
        code: typeof code === 'number' ? code : null,
        signal: signalName ?? null,
        stdout: Buffer.concat(stdoutChunks).toString('utf8'),
        stderr: stderrTail.text(),
        stderrBytes: stderrTail.bytes,
        stderrOverflow: stderrTail.overflow,
        stdoutOverflow,
        timedOut,
        aborted,
        spawnError,
        durationMs: Date.now() - startedAt,
        pid: child && child.pid ? child.pid : null,
      });
    };

    /** Ensure the promise settles even if the OS never delivers a close event. */
    const armHardKillTimeout = () => {
      if (hardKillTimer) return;
      hardKillTimer = setTimeout(() => {
        hardKillTimer = null;
        if (settled) return;
        if (child) {
          try {
            child.kill('SIGKILL');
          } catch {
            /* ignore */
          }
        }
        finish(null, 'SIGKILL');
      }, 3000);
    };

    if (signal && signal.aborted) {
      aborted = true;
      finish(null, null);
      return;
    }

    try {
      child = spawn(command, args, {
        cwd,
        env: env || process.env,
        stdio: ['pipe', 'pipe', 'pipe'],
        detached,
        windowsHide: true,
      });
    } catch (error) {
      spawnError = error instanceof Error ? error : new Error(String(error));
      finish(null, null);
      return;
    }

    if (onSpawn) {
      try {
        onSpawn(child);
      } catch {
        /* observer must not break execution */
      }
    }

    child.once('error', (error) => {
      if (!spawnError) spawnError = error instanceof Error ? error : new Error(String(error));
      if (!child || !child.pid) finish(null, null);
    });

    child.once('close', (code, signalName) => {
      finish(typeof code === 'number' ? code : null, signalName ?? null);
    });

    if (child.stdout) {
      child.stdout.on('data', (chunk) => {
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        if (onStdout) {
          try {
            onStdout(buf);
          } catch {
            /* ignore observer errors */
          }
        }
        if (stdoutBytes < maxStdoutBytes) {
          const remaining = maxStdoutBytes - stdoutBytes;
          if (buf.length <= remaining) {
            stdoutChunks.push(buf);
            stdoutBytes += buf.length;
          } else {
            stdoutChunks.push(buf.subarray(0, remaining));
            stdoutBytes = maxStdoutBytes;
            stdoutOverflow = true;
          }
        } else {
          stdoutOverflow = true;
        }
      });
    }

    if (child.stderr) {
      child.stderr.on('data', (chunk) => {
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        if (onStderr) {
          try {
            onStderr(buf);
          } catch {
            /* ignore observer errors */
          }
        }
        stderrTail.push(buf);
      });
    }

    if (child.stdin) {
      child.stdin.on('error', () => {
        /* EPIPE when the child exits before reading all of stdin */
      });
      if (input === null || input === undefined) {
        child.stdin.end();
      } else {
        child.stdin.end(Buffer.isBuffer(input) ? input : Buffer.from(String(input), 'utf8'));
      }
    }

    if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
      timeoutTimer = setTimeout(() => {
        timeoutTimer = null;
        if (settled) return;
        timedOut = true;
        killTree(child, 'SIGKILL');
        armHardKillTimeout();
      }, timeoutMs);
    }

    if (signal) {
      abortListener = () => {
        if (settled) return;
        aborted = true;
        killTree(child, 'SIGKILL');
        armHardKillTimeout();
      };
      try {
        signal.addEventListener('abort', abortListener, { once: true });
      } catch {
        abortListener = null;
      }
    }
  });
}
