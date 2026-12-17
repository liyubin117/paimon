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
 * lib/runtime.js — owner of the private pypaimon environment for the Host half.
 *
 * Creates/owns a private venv under the configured data dir, installs and switches
 * the `pypaimon` version from PyPI as a background job, reports an environment Status,
 * lists available PyPI versions (cached, degrading instead of throwing), and invokes
 * `runner/paimon_runner.py` with one JSON request on stdin and one JSON envelope back.
 *
 * The data dir holds `venv/`, `state.json` (installed pypaimon version) and
 * `settings.json` (the user-selected default warehouse).
 *
 * Public surface (see CONTRACT.md section 2):
 *   createRuntime({ config, pluginDir, logger }) →
 *     { status, listVersions, install, installStatus, uninstall, run,
 *       settings, updateSettings, effectiveWarehouse, dispose }
 *
 * Plain ESM, `node:` builtins only — never import `@deepseek-ai/*` or npm packages.
 */

import { existsSync, readFileSync, statSync } from 'node:fs';
import { mkdir, readFile, rename, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import process from 'node:process';

import {
  createByteTail,
  discoverPython,
  expandUserPath,
  firstLine,
  isExecutableFile,
  killTree,
  lastLine,
  pipProcessEnv,
  PROBE_TIMEOUT_MS,
  pythonProcessEnv,
  runProcess,
  tailUtf8,
  venvPipPath,
  venvPythonPath,
} from './python.js';

const DEFAULT_REQUEST_TIMEOUT_MS = 120_000;
const DEFAULT_INSTALL_TIMEOUT_MS = 600_000;
const DEFAULT_MAX_ROWS = 200;
const DEFAULT_DATABASE = 'default';

/** pip output kept in the live InstallJob.log. */
const INSTALL_LOG_LIMIT_BYTES = 32 * 1024;
/** stderr tail returned in a RunResult. */
const RUN_STDERR_LIMIT_BYTES = 8 * 1024;
/** stdout ceiling for one runner envelope (defensive memory bound). */
const RUN_STDOUT_LIMIT_BYTES = 32 * 1024 * 1024;
/** venv creation is never allowed to hang longer than this, even with a huge install timeout. */
const VENV_TIMEOUT_CEILING_MS = 180_000;

const PYPI_URL = 'https://pypi.org/pypi/pypaimon/json';
const PYPI_TIMEOUT_MS = 8_000;
const PIP_INDEX_TIMEOUT_MS = 20_000;
const VERSIONS_TTL_MS = 5 * 60 * 1000;
/**
 * Last-resort version list: enough for the Settings select to stay usable when both
 * PyPI JSON (Node's fetch can be blocked in the desktop Host) and `pip index` fail.
 */
const BUNDLED_PYPAIMON_VERSIONS = Object.freeze([
  '2.1.0',
  '2.0.0',
  '1.4.2',
  '1.4.1',
  '1.3.2',
  '1.3.1',
  '1.3.0',
  '0.2.0',
]);
const DISCOVERY_TTL_MS = 5 * 60 * 1000;
const DISCOVERY_FAILURE_TTL_MS = 15 * 1000;
const INSTALLED_CACHE_MS = 1500;

const ENVELOPE_ERROR_TYPES = new Set(['ValidationError', 'UnsupportedError', 'PaimonError', 'RuntimeError']);
const PYPAIMON_VERSION_RE = /^[0-9A-Za-z][0-9A-Za-z._+-]{0,63}$/;
/** Ceiling for a user-entered default warehouse in settings.json. */
const MAX_WAREHOUSE_CHARS = 4096;
/** A storage URI such as s3://bucket/warehouse (stored verbatim, never mkdir'd). */
const STORAGE_URI_RE = /^[A-Za-z][A-Za-z0-9+.-]*:\/\//;

/** @param {unknown} error */
function errorMessage(error) {
  if (error instanceof Error) return error.message || error.name;
  if (typeof error === 'string') return error;
  try {
    return JSON.stringify(error);
  } catch {
    return String(error);
  }
}

/**
 * Build a warehouse validation failure the Settings route can map to HTTP 400.
 *
 * @param {string} message - what is wrong and what the caller should do instead.
 * @returns {Error} error with `code === 'INVALID_WAREHOUSE'`.
 */
function invalidWarehouse(message) {
  const error = new Error(message);
  error.code = 'INVALID_WAREHOUSE';
  return error;
}

/** Wrap a logger so a broken/partial logger can never break the runtime. */
function makeLogger(logger) {
  const source = logger && typeof logger === 'object' ? logger : {};
  const bind = (level) => {
    const fn = typeof source[level] === 'function' ? source[level] : null;
    return (message) => {
      if (!fn) return;
      try {
        fn.call(source, message);
      } catch {
        /* a logging failure must not fail the runtime */
      }
    };
  };
  return { info: bind('info'), warn: bind('warn'), error: bind('error') };
}

/** Semver-ish part extraction for sorting PyPI releases (pre-releases fall back to strings). */
function versionParts(version) {
  const match = /^(\d+)(?:\.(\d+))?(?:\.(\d+))?/.exec(String(version));
  return match ? [Number(match[1] || 0), Number(match[2] || 0), Number(match[3] || 0)] : null;
}

/** Ascending comparison used to sort PyPI release versions newest-first. */
function compareVersions(a, b) {
  const left = versionParts(a);
  const right = versionParts(b);
  if (left && right) {
    for (let index = 0; index < 3; index += 1) {
      if (left[index] !== right[index]) return left[index] - right[index];
    }
    return String(a).localeCompare(String(b));
  }
  if (left) return 1;
  if (right) return -1;
  return String(a).localeCompare(String(b));
}

/**
 * Resolve the runtime data directory per CONTRACT.md:
 * `config.dataDir`, else `$DSH_HOME/paimon`, else `~/.dsh/paimon`.
 *
 * Exported so sibling modules (the docs cache) share the exact same resolution.
 *
 * @param {{ dataDir?: string|null }} config
 * @returns {string} absolute path
 */
export function resolveDataDir(config) {
  const configured = typeof config.dataDir === 'string' && config.dataDir.trim() ? config.dataDir.trim() : null;
  if (configured) return path.resolve(expandUserPath(configured));
  const dshHome = typeof process.env.DSH_HOME === 'string' && process.env.DSH_HOME.trim() ? process.env.DSH_HOME.trim() : null;
  if (dshHome) return path.resolve(expandUserPath(dshHome), 'paimon');
  return path.join(os.homedir(), '.dsh', 'paimon');
}

/** Parse the PyPI JSON payload into the contract's Versions entries. */
function parsePypiPayload(payload) {
  if (!payload || typeof payload !== 'object' || !payload.releases || typeof payload.releases !== 'object') {
    throw new Error('unexpected PyPI payload (missing "releases")');
  }
  const info = payload.info && typeof payload.info === 'object' ? payload.info : {};
  /** @type {{version: string, uploadedAt: string|null, requiresPython: string|null}[]} */
  const versions = [];
  for (const [version, files] of Object.entries(payload.releases)) {
    if (!Array.isArray(files) || files.length === 0) continue;
    let uploadedAt = null;
    let requiresPython = null;
    for (const file of files) {
      if (!file || typeof file !== 'object') continue;
      const uploaded =
        typeof file.upload_time_iso_8601 === 'string'
          ? file.upload_time_iso_8601
          : typeof file.upload_time === 'string'
            ? file.upload_time
            : null;
      if (uploaded && (!uploadedAt || uploaded > uploadedAt)) uploadedAt = uploaded;
      if (!requiresPython && typeof file.requires_python === 'string' && file.requires_python) {
        requiresPython = file.requires_python;
      }
    }
    versions.push({ version, uploadedAt, requiresPython });
  }
  versions.sort((left, right) => compareVersions(right.version, left.version));

  const infoVersion = typeof info.version === 'string' && info.version ? info.version : null;
  const latest = infoVersion || (versions[0] ? versions[0].version : null);
  if (latest) {
    const entry = versions.find((candidate) => candidate.version === latest);
    if (entry && !entry.requiresPython && typeof info.requires_python === 'string' && info.requires_python) {
      entry.requiresPython = info.requires_python;
    }
  }
  return { versions, latest };
}

/**
 * Parse the output of `<python> -m pip index versions pypaimon` (pip >= 21.2).
 *
 * pip prints:
 *   pypaimon (2.1.0)
 *   Available versions: 2.1.0, 2.0.0, 1.4.2, ...
 * and may prepend/append warning lines (ExperimentalWarning, cache warnings) on either
 * stream, so the whole combined output is scanned instead of strict line matching.
 *
 * @param {string} text
 * @returns {{version: string, uploadedAt: null, requiresPython: null}[]}
 */
function parsePipIndexVersions(text) {
  const found = new Set();
  const source = typeof text === 'string' ? text : '';
  const available = /Available versions:\s*(.+)/i.exec(source);
  if (available) {
    for (const part of available[1].split(',')) {
      const version = part.trim();
      if (/^[0-9][0-9A-Za-z._+-]*$/.test(version)) found.add(version);
    }
  }
  for (const match of source.matchAll(/^\s*pypaimon\s+\(([^)]+)\)/gim)) {
    const version = match[1].trim();
    if (/^[0-9][0-9A-Za-z._+-]*$/.test(version)) found.add(version);
  }
  return [...found]
    .map((version) => ({ version, uploadedAt: null, requiresPython: null }))
    .sort((left, right) => compareVersions(right.version, left.version));
}

/** Turn a raw stdout blob into the runner envelope, tolerating stray diagnostic lines. */
function parseRunnerEnvelope(stdout) {
  const text = typeof stdout === 'string' ? stdout.trim() : '';
  if (!text) return { ok: false, error: 'runner produced no JSON envelope (empty stdout)' };

  const candidates = [text];
  const lines = text
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter(Boolean);
  if (lines.length > 1) candidates.push(lines[lines.length - 1]);
  const firstBrace = text.indexOf('{');
  const lastBrace = text.lastIndexOf('}');
  if (firstBrace >= 0 && lastBrace > firstBrace) candidates.push(text.slice(firstBrace, lastBrace + 1));

  let parseError = null;
  let sawJson = false;
  for (const candidate of candidates) {
    try {
      const parsed = JSON.parse(candidate);
      sawJson = true;
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed) && typeof parsed.ok === 'boolean') {
        return { ok: true, envelope: parsed };
      }
      parseError = 'runner envelope is not a JSON object with a boolean "ok" field';
    } catch (error) {
      parseError = errorMessage(error);
    }
  }
  if (sawJson && parseError && parseError.startsWith('runner envelope')) return { ok: false, error: parseError };
  return {
    ok: false,
    error: `runner produced no valid JSON envelope (${parseError || 'unparseable output'}; stdout: ${firstLine(text, 160) || '<empty>'})`,
  };
}

/**
 * Create the pypaimon runtime manager.
 *
 * @param {{
 *   config?: {
 *     pythonPath?: string|null,
 *     dataDir?: string|null,
 *     defaultWarehouse?: string|null,
 *     defaultDatabase?: string,
 *     maxRows?: number,
 *     requestTimeoutMs?: number,
 *     installTimeoutMs?: number,
 *   },
 *   pluginDir: string,
 *   logger?: { info?: Function, warn?: Function, error?: Function },
 * }} options
 * @returns {{
 *   status: () => Promise<object>,
 *   listVersions: (options?: { refresh?: boolean }) => Promise<object>,
 *   install: (version: string) => Promise<object>,
 *   installStatus: () => object,
 *   uninstall: () => Promise<object>,
 *   run: (request: object, options?: { timeoutMs?: number, signal?: AbortSignal|null }) => Promise<object>,
 *   settings: () => object,
 *   updateSettings: (patch: { defaultWarehouse?: string|null }) => Promise<object>,
 *   effectiveWarehouse: () => string|null,
 *   dispose: () => void,
 * }}
 */
export function createRuntime(options = {}) {
  const opts = options && typeof options === 'object' ? options : {};
  const rawConfig = opts.config && typeof opts.config === 'object' ? opts.config : {};
  const logger = makeLogger(opts.logger);

  const cfg = {
    pythonPath:
      typeof rawConfig.pythonPath === 'string' && rawConfig.pythonPath.trim() ? rawConfig.pythonPath.trim() : null,
    dataDir: resolveDataDir(rawConfig),
    defaultWarehouse:
      typeof rawConfig.defaultWarehouse === 'string' && rawConfig.defaultWarehouse.trim()
        ? rawConfig.defaultWarehouse.trim()
        : null,
    defaultDatabase:
      typeof rawConfig.defaultDatabase === 'string' && rawConfig.defaultDatabase.trim()
        ? rawConfig.defaultDatabase.trim()
        : DEFAULT_DATABASE,
    maxRows:
      Number.isFinite(rawConfig.maxRows) && rawConfig.maxRows > 0 ? Math.floor(rawConfig.maxRows) : DEFAULT_MAX_ROWS,
    requestTimeoutMs:
      Number.isFinite(rawConfig.requestTimeoutMs) && rawConfig.requestTimeoutMs > 0
        ? Math.floor(rawConfig.requestTimeoutMs)
        : DEFAULT_REQUEST_TIMEOUT_MS,
    installTimeoutMs:
      Number.isFinite(rawConfig.installTimeoutMs) && rawConfig.installTimeoutMs > 0
        ? Math.floor(rawConfig.installTimeoutMs)
        : DEFAULT_INSTALL_TIMEOUT_MS,
  };

  const resolvedPluginDir =
    typeof opts.pluginDir === 'string' && opts.pluginDir.trim() ? path.resolve(expandUserPath(opts.pluginDir.trim())) : null;

  const venvDir = path.join(cfg.dataDir, 'venv');
  const statePath = path.join(cfg.dataDir, 'state.json');
  const settingsPath = path.join(cfg.dataDir, 'settings.json');

  // ---- mutable runtime state -------------------------------------------------

  let disposed = false;

  /** @type {string|null} User-selected warehouse from settings.json; null = use config. */
  let savedWarehouse = readSavedWarehouse();

  /** @type {{state: string, version: string|null, startedAt: number|null, endedAt: number|null, log: string, error: string|null}} */
  let installJob = idleJob();
  /** @type {{version: string, cancelled: boolean, currentChild: import('node:child_process').ChildProcess|null, logTail: ReturnType<typeof createByteTail>, installedVersion: string|null}|null} */
  let activeInstall = null;
  /** @type {{at: number, value: {path:string, version:string, source:string}|null, error: string|null}|null} */
  let discoveryCache = null;
  /** @type {{at: number, versions: object[], latest: string|null}|null} */
  let versionsCache = null;
  /** @type {Promise<{versions: object[], latest: string|null}>|null} */
  let versionsFetch = null;
  /** @type {{venvPython: string, at: number, value: {known:boolean, version:string|null, error:string|null}, promise: Promise<any>|null}|null} */
  let installedProbe = null;

  const runChildren = new Set();

  // ---- small helpers ---------------------------------------------------------

  function idleJob() {
    return { state: 'idle', version: null, startedAt: null, endedAt: null, log: '', error: null };
  }

  function jobSnapshot() {
    return {
      state: installJob.state,
      version: installJob.version,
      startedAt: installJob.startedAt,
      endedAt: installJob.endedAt,
      log: installJob.log,
      error: installJob.error,
    };
  }

  /**
   * Load `<dataDir>/settings.json` synchronously so the very first tool call already
   * sees the user's warehouse. A missing file means "not configured"; unparseable JSON
   * or a wrong field type is ignored with a warning and the config fallback stays active.
   *
   * @returns {string|null} the saved default warehouse, or null.
   */
  function readSavedWarehouse() {
    let raw;
    try {
      raw = readFileSync(settingsPath, 'utf8');
    } catch (error) {
      if (error && error.code !== 'ENOENT') logger.warn(`[paimon] ignoring ${settingsPath}: ${errorMessage(error)}`);
      return null;
    }
    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch (error) {
      logger.warn(`[paimon] ignoring ${settingsPath}: ${errorMessage(error)}`);
      return null;
    }
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
      logger.warn(`[paimon] ignoring ${settingsPath}: expected a JSON object`);
      return null;
    }
    const value = parsed.defaultWarehouse;
    if (value === undefined || value === null) return null;
    if (typeof value !== 'string') {
      logger.warn(`[paimon] ignoring ${settingsPath}: "defaultWarehouse" must be a string or null`);
      return null;
    }
    const trimmed = value.trim();
    return trimmed.length === 0 ? null : trimmed;
  }

  /** Where the effective warehouse comes from: the settings file, the bundle config, or nowhere. */
  function warehouseSource() {
    return savedWarehouse !== null ? 'settings' : cfg.defaultWarehouse !== null ? 'config' : null;
  }

  /**
   * The warehouse a tool call without an explicit `warehouse` uses: the Settings choice
   * first, then the bundle config. Synchronous so tools need no extra await.
   *
   * @returns {string|null}
   */
  function effectiveWarehouse() {
    return savedWarehouse ?? cfg.defaultWarehouse;
  }

  /**
   * Public Settings view of the default warehouse.
   *
   * @returns {{
   *   defaultWarehouse: string|null,
   *   source: 'settings'|'config'|null,
   *   configDefaultWarehouse: string|null,
   *   saved: boolean,
   *   settingsPath: string,
   * }}
   */
  function settingsSnapshot() {
    return {
      defaultWarehouse: effectiveWarehouse(),
      source: warehouseSource(),
      configDefaultWarehouse: cfg.defaultWarehouse,
      saved: savedWarehouse !== null,
      settingsPath,
    };
  }

  function configSnapshot() {
    return {
      dataDir: cfg.dataDir,
      defaultWarehouse: effectiveWarehouse(),
      defaultWarehouseSource: warehouseSource(),
      defaultDatabase: cfg.defaultDatabase,
      maxRows: cfg.maxRows,
    };
  }

  function minimalStatus(errorText) {
    return {
      ready: false,
      python: { base: null, version: null, source: null },
      venv: { path: venvDir, exists: false },
      pypaimon: { installed: false, version: null },
      install: jobSnapshot(),
      config: configSnapshot(),
      error: errorText,
    };
  }

  function venvTimeoutMs() {
    return Math.min(cfg.installTimeoutMs, VENV_TIMEOUT_CEILING_MS);
  }

  function installedProbeInvalidate() {
    installedProbe = null;
  }

  function throwIfCancelled(handle) {
    if (handle.cancelled) {
      const error = new Error('install cancelled');
      error.code = 'INSTALL_CANCELLED';
      throw error;
    }
  }

  function registerInstallChild(handle, child) {
    if (handle.cancelled) {
      killTree(child, 'SIGKILL');
      return;
    }
    handle.currentChild = child;
  }

  // ---- data dir / state.json / settings.json ---------------------------------

  async function ensureDataDir() {
    try {
      await mkdir(cfg.dataDir, { recursive: true, mode: 0o700 });
    } catch (error) {
      throw new Error(`prepare data dir: ${errorMessage(error)}`);
    }
    return cfg.dataDir;
  }

  async function readState() {
    let raw;
    try {
      raw = await readFile(statePath, 'utf8');
    } catch {
      return null;
    }
    try {
      const parsed = JSON.parse(raw);
      if (
        parsed &&
        typeof parsed === 'object' &&
        typeof parsed.pypaimonVersion === 'string' &&
        parsed.pypaimonVersion.trim()
      ) {
        return { pypaimonVersion: parsed.pypaimonVersion.trim() };
      }
      logger.warn(`[paimon] ignoring ${statePath}: missing "pypaimonVersion"`);
      return null;
    } catch (error) {
      logger.warn(`[paimon] ignoring unreadable ${statePath}: ${errorMessage(error)}`);
      return null;
    }
  }

  /**
   * Write one JSON document atomically: temp file with mode 0600, then rename. If the
   * rename is refused (some filesystems) fall back to a direct write, exactly like the
   * pypaimon state file.
   *
   * @param {string} targetPath - absolute file path.
   * @param {string} body - complete file text.
   * @returns {Promise<void>}
   */
  async function writeJsonAtomic(targetPath, body) {
    const tmpPath = `${targetPath}.tmp-${process.pid}-${Date.now()}`;
    try {
      await writeFile(tmpPath, body, { mode: 0o600 });
      await rename(tmpPath, targetPath);
      return;
    } catch (error) {
      await rm(tmpPath, { force: true }).catch(() => {});
      await writeFile(targetPath, body, { mode: 0o600 });
    }
  }

  async function writeState(version) {
    await ensureDataDir();
    const body = `${JSON.stringify({ pypaimonVersion: version }, null, 2)}\n`;
    try {
      await writeJsonAtomic(statePath, body);
    } catch (error) {
      throw new Error(`save state: ${errorMessage(error)}`);
    }
  }

  /**
   * Persist the user-selected default warehouse; `null` means "fall back to the config".
   *
   * @param {string|null} warehouse
   * @returns {Promise<void>}
   */
  async function writeSettings(warehouse) {
    await ensureDataDir();
    const body = `${JSON.stringify({ defaultWarehouse: warehouse }, null, 2)}\n`;
    try {
      await writeJsonAtomic(settingsPath, body);
    } catch (error) {
      throw new Error(`save settings: ${errorMessage(error)}`);
    }
  }

  /**
   * Update the user's default warehouse.
   *
   * `{ defaultWarehouse }` semantics:
   *  - absent / undefined: no change, only the current snapshot is returned;
   *  - null or whitespace-only: clear the override, so the bundle config applies again;
   *  - a non-empty string: a storage URI is stored verbatim, otherwise the value is
   *    treated as a local path (`~` expanded, resolved), created when missing and
   *    refused when it exists but is not a directory.
   *
   * @param {{ defaultWarehouse?: string|null }} patch
   * @returns {Promise<object>} the Settings snapshot plus `created` (directory was made).
   * @throws {Error} with `code === 'INVALID_WAREHOUSE'` when the value cannot be used.
   */
  async function updateSettings(patch) {
    const body = patch !== null && typeof patch === 'object' && !Array.isArray(patch) ? patch : {};
    const rawValue = body.defaultWarehouse;
    let changed = false;
    let created = false;

    if (rawValue !== undefined) {
      if (rawValue === null) {
        savedWarehouse = null;
        changed = true;
      } else if (typeof rawValue !== 'string') {
        throw invalidWarehouse(
          'warehouse must be a local directory path, a storage URI such as s3://bucket/warehouse, or null to clear it',
        );
      } else {
        const trimmed = rawValue.trim();
        if (trimmed.length === 0) {
          savedWarehouse = null;
        } else if (trimmed.length > MAX_WAREHOUSE_CHARS) {
          throw invalidWarehouse(
            `warehouse is too long (max ${MAX_WAREHOUSE_CHARS} characters); pass a shorter local directory or storage URI`,
          );
        } else if (trimmed.includes('\u0000')) {
          throw invalidWarehouse(
            'warehouse must not contain NUL characters; pass a local directory path or storage URI such as s3://bucket/warehouse',
          );
        } else if (STORAGE_URI_RE.test(trimmed)) {
          savedWarehouse = trimmed;
        } else {
          const target = path.resolve(expandUserPath(trimmed));
          let stats = null;
          try {
            stats = statSync(target);
          } catch (error) {
            if (error && error.code !== 'ENOENT') {
              throw invalidWarehouse(
                `warehouse path ${target} could not be inspected (${errorMessage(error)}); pass an accessible directory or a storage URI`,
              );
            }
            /* ENOENT is the normal "create it" case; mkdir below reports real problems */
          }
          if (stats !== null && !stats.isDirectory()) {
            throw invalidWarehouse(
              `warehouse path ${target} exists but is not a directory; pass an existing directory, a new directory path, or a storage URI`,
            );
          }
          if (stats === null) {
            try {
              await mkdir(target, { recursive: true });
            } catch (error) {
              throw invalidWarehouse(
                `warehouse directory ${target} could not be created (${errorMessage(error)}); pass an existing writable directory or a storage URI`,
              );
            }
            created = true;
          }
          savedWarehouse = target;
        }
        changed = true;
      }

      if (changed) {
        try {
          await writeSettings(savedWarehouse);
        } catch (error) {
          /* Keep memory and disk consistent: reload whatever is actually persisted. */
          savedWarehouse = readSavedWarehouse();
          throw error;
        }
      }
    }

    return { ...settingsSnapshot(), created };
  }

  async function clearState() {
    await rm(statePath, { force: true }).catch(() => {});
  }

  // ---- python discovery ------------------------------------------------------

  async function basePython() {
    const now = Date.now();
    if (discoveryCache) {
      const ttl = discoveryCache.value ? DISCOVERY_TTL_MS : DISCOVERY_FAILURE_TTL_MS;
      if (now - discoveryCache.at < ttl) {
        if (discoveryCache.value) return discoveryCache.value;
        throw new Error(discoveryCache.error);
      }
    }
    const result = await discoverPython({ pythonPath: cfg.pythonPath, timeoutMs: PROBE_TIMEOUT_MS });
    if (result.python) {
      discoveryCache = { at: now, value: result.python, error: null };
      logger.info(
        `[paimon] python: ${result.python.path} (${result.python.version}) source=${result.python.source}`,
      );
      return result.python;
    }
    const message = `discover python: ${result.error}`;
    discoveryCache = { at: now, value: null, error: message };
    logger.warn(`[paimon] ${message}`);
    throw new Error(message);
  }

  async function findPythonInterpreter(exclude = []) {
    if (exclude.length === 0) return basePython();
    const result = await discoverPython({
      pythonPath: cfg.pythonPath,
      timeoutMs: PROBE_TIMEOUT_MS,
      exclude,
    });
    if (!result.python) throw new Error(`discover python: ${result.error}`);
    return result.python;
  }

  // ---- installed pypaimon detection -----------------------------------------

  /**
   * Cheap, bounded version probe: importlib.metadata only (never imports pypaimon itself).
   * `known:false` means the probe could not run at all, so state.json may be used instead.
   */
  async function probeInstalledVersion(venvPython) {
    const script = [
      'import importlib.metadata as m',
      'try:',
      "    print(m.version('pypaimon'))",
      'except Exception:',
      "    print('')",
      '',
    ].join('\n');
    const result = await runProcess({
      command: venvPython,
      args: ['-c', script],
      timeoutMs: PROBE_TIMEOUT_MS,
      env: pythonProcessEnv(),
      maxStderrBytes: 4 * 1024,
    });
    if (result.spawnError) {
      return { known: false, version: null, error: `cannot execute ${venvPython}` };
    }
    if (result.timedOut) {
      return { known: false, version: null, error: `version probe timed out after ${PROBE_TIMEOUT_MS}ms` };
    }
    if (result.code !== 0) {
      return {
        known: false,
        version: null,
        error: `version probe exited with code ${result.code}${firstLine(result.stderr) ? `: ${firstLine(result.stderr)}` : ''}`,
      };
    }
    const output = result.stdout.trim();
    if (!output) return { known: true, version: null, error: null };
    const last = output.split(/\r?\n/).pop() || '';
    const version = last.trim();
    return version
      ? { known: true, version, error: null }
      : { known: true, version: null, error: null };
  }

  async function detectInstalledVersion(venvPython) {
    const now = Date.now();
    if (installedProbe && installedProbe.venvPython === venvPython) {
      if (installedProbe.promise) return installedProbe.promise;
      if (now - installedProbe.at < INSTALLED_CACHE_MS) return installedProbe.value;
    }
    const record = {
      venvPython,
      at: now,
      value: { known: false, version: null, error: null },
      promise: probeInstalledVersion(venvPython),
    };
    installedProbe = record;
    const value = await record.promise;
    record.value = value;
    record.at = Date.now();
    record.promise = null;
    return value;
  }

  async function currentInstalledVersion() {
    try {
      const venvPython = venvPythonPath(venvDir);
      if (!isExecutableFile(venvPython)) return null;
      const detected = await detectInstalledVersion(venvPython);
      if (detected.known) return detected.version;
      const state = await readState();
      return state ? state.pypaimonVersion : null;
    } catch {
      return null;
    }
  }

  // ---- Status ----------------------------------------------------------------

  async function buildStatus() {
    /** @type {string[]} */
    const errors = [];
    let pythonInfo = { base: null, version: null, source: null };

    try {
      const python = await basePython();
      pythonInfo = { base: python.path, version: python.version, source: python.source };
    } catch (error) {
      errors.push(errorMessage(error));
    }

    const venvPython = venvPythonPath(venvDir);
    const venvExists = isExecutableFile(venvPython);
    let pypaimonInfo = { installed: false, version: null };

    if (venvExists) {
      try {
        const detected = await detectInstalledVersion(venvPython);
        if (detected.known && detected.version) {
          pypaimonInfo = { installed: true, version: detected.version };
        } else if (!detected.known) {
          const state = await readState();
          if (state) {
            pypaimonInfo = { installed: true, version: state.pypaimonVersion };
            logger.warn(
              `[paimon] could not detect pypaimon version (${detected.error || 'unknown error'}); using state.json`,
            );
          } else {
            errors.push(`detect pypaimon version: ${detected.error || 'unknown error'}`);
          }
        }
      } catch (error) {
        errors.push(`detect pypaimon version: ${errorMessage(error)}`);
      }
    } else if (installJob.state !== 'running' && existsSync(venvDir)) {
      errors.push(`create venv: ${venvDir} exists but its python is missing; reinstall the runtime`);
    }

    return {
      ready: Boolean(venvExists && pypaimonInfo.version),
      python: pythonInfo,
      venv: { path: venvDir, exists: venvExists },
      pypaimon: pypaimonInfo,
      install: jobSnapshot(),
      config: configSnapshot(),
      error: errors.length ? errors.join('; ') : null,
    };
  }

  /**
   * Environment Status. Never throws and never touches the network; bounded python
   * probes are cached for a short time so the settings UI can poll this cheaply.
   *
   * @returns {Promise<object>} Status per CONTRACT.md section 2
   */
  async function status() {
    try {
      return await buildStatus();
    } catch (error) {
      const message = `status: ${errorMessage(error)}`;
      logger.error(`[paimon] ${message}`);
      return minimalStatus(message);
    }
  }

  // ---- PyPI versions ---------------------------------------------------------

  async function fetchPypiVersions() {
    if (typeof fetch !== 'function') throw new Error('global fetch is not available in this Node.js runtime');
    const controller = typeof AbortController === 'function' ? new AbortController() : null;
    const timer = controller
      ? setTimeout(() => {
          try {
            controller.abort();
          } catch {
            /* ignore */
          }
        }, PYPI_TIMEOUT_MS)
      : null;
    if (timer && typeof timer.unref === 'function') timer.unref();

    let response;
    try {
      response = await fetch(PYPI_URL, {
        headers: { accept: 'application/json', 'user-agent': 'dsh-paimon/0.1' },
        signal: controller ? controller.signal : undefined,
      });
    } catch (error) {
      if (error && (error.name === 'AbortError' || error.code === 'ABORT_ERR')) {
        throw new Error(`PyPI request timed out after ${PYPI_TIMEOUT_MS}ms`);
      }
      throw error;
    } finally {
      if (timer) clearTimeout(timer);
    }

    if (!response || !response.ok) {
      throw new Error(`PyPI answered HTTP ${response ? response.status : 'no response'}`);
    }
    let payload;
    try {
      payload = await response.json();
    } catch (error) {
      throw new Error(`PyPI returned invalid JSON: ${errorMessage(error)}`);
    }
    return parsePypiPayload(payload);
  }

  /**
   * Fallback PyPI discovery through the pip that will actually perform the install.
   * In the desktop Host process Node's global fetch can be unable to reach PyPI while
   * pip/curl work, so `pip index versions` is the authoritative fallback.
   * Prefers the venv pip when the venv exists, else the base interpreter's `-m pip`.
   *
   * @returns {Promise<{versions: object[], latest: string}>}
   */
  async function discoverVersionsFromPip() {
    let python;
    const venvPython = venvPythonPath(venvDir);
    if (isExecutableFile(venvPython)) {
      python = venvPython;
    } else {
      python = (await basePython()).path;
    }

    const result = await runProcess({
      command: python,
      args: ['-m', 'pip', 'index', 'versions', 'pypaimon'],
      timeoutMs: PIP_INDEX_TIMEOUT_MS,
      env: pipProcessEnv(),
      maxStdoutBytes: 256 * 1024,
      maxStderrBytes: 256 * 1024,
    });
    if (result.spawnError) {
      throw new Error(`cannot execute ${python} -m pip (${result.spawnError.code || result.spawnError.message})`);
    }
    if (result.timedOut) throw new Error(`pip index timed out after ${PIP_INDEX_TIMEOUT_MS}ms`);
    if (result.code !== 0) {
      const detail = lastLine(result.stderr) || lastLine(result.stdout);
      throw new Error(`pip index exited with code ${result.code}${detail ? `: ${detail}` : ''}`);
    }
    const versions = parsePipIndexVersions(`${result.stdout}\n${result.stderr}`);
    if (versions.length === 0) throw new Error('pip index printed no pypaimon versions');
    return { versions, latest: versions[0].version };
  }

  /**
   * List available pypaimon versions.
   *
   * Order of attempts: PyPI JSON (rich `uploadedAt`/`requiresPython`) → `<python> -m pip
   * index versions pypaimon` (works where Node's fetch cannot reach PyPI) → the 5-minute
   * cache with `stale:true` → the bundled known-release list with `stale:true`. The
   * returned `versions` array is never empty, and network problems never throw.
   *
   * @param {{ refresh?: boolean }} [options]
   * @returns {Promise<object>} Versions per CONTRACT.md section 2
   */
  async function listVersions(options = {}) {
    const refresh = Boolean(options && options.refresh);
    const installed = await currentInstalledVersion();
    const now = Date.now();

    if (!refresh && versionsCache && now - versionsCache.at < VERSIONS_TTL_MS) {
      return {
        ok: true,
        versions: versionsCache.versions,
        installed,
        latest: versionsCache.latest,
        stale: false,
        message: null,
      };
    }

    /** @type {string[]} */
    const failures = [];

    // 1. PyPI JSON: gives uploadedAt/requiresPython.
    try {
      if (!versionsFetch) {
        versionsFetch = fetchPypiVersions().finally(() => {
          versionsFetch = null;
        });
      }
      const fetched = await versionsFetch;
      versionsCache = { at: Date.now(), versions: fetched.versions, latest: fetched.latest };
      return {
        ok: true,
        versions: fetched.versions,
        installed,
        latest: fetched.latest,
        stale: false,
        message: null,
      };
    } catch (error) {
      failures.push(`PyPI JSON: ${errorMessage(error)}`);
      logger.warn(
        `[paimon] PyPI JSON unavailable (${errorMessage(error)}); falling back to "python -m pip index versions pypaimon"`,
      );
    }

    // 2. pip index: the interpreter that would perform the install, bounded to ~20s.
    try {
      const fetched = await discoverVersionsFromPip();
      versionsCache = { at: Date.now(), versions: fetched.versions, latest: fetched.latest };
      logger.info(`[paimon] version list from pip index (${fetched.versions.length} versions)`);
      return {
        ok: true,
        versions: fetched.versions,
        installed,
        latest: fetched.latest,
        stale: false,
        message: null,
      };
    } catch (error) {
      failures.push(`pip index: ${errorMessage(error)}`);
      logger.warn(`[paimon] pip index version list unavailable: ${errorMessage(error)}`);
    }

    // 3. Cache from an earlier successful answer (not cached itself: it is degraded).
    if (versionsCache) {
      return {
        ok: true,
        versions: versionsCache.versions,
        installed,
        latest: versionsCache.latest,
        stale: true,
        message: `${failures.join('; ')}; showing the cached version list`,
      };
    }

    // 4. Bundled list so the Settings select is never empty and install stays possible.
    const bundled = BUNDLED_PYPAIMON_VERSIONS.map((version) => ({
      version,
      uploadedAt: null,
      requiresPython: null,
    }));
    return {
      ok: true,
      versions: bundled,
      installed,
      latest: bundled[0] ? bundled[0].version : null,
      stale: true,
      message: `${failures.join('; ')}; showing a bundled pypaimon release list`,
    };
  }

  // ---- install / uninstall ---------------------------------------------------

  function normalizeVersion(version) {
    if (typeof version !== 'string') return null;
    const trimmed = version.trim();
    if (!PYPAIMON_VERSION_RE.test(trimmed)) return null;
    return trimmed;
  }

  async function createVenv(python, handle) {
    const timeoutMs = venvTimeoutMs();
    const result = await runProcess({
      command: python.path,
      args: ['-m', 'venv', venvDir],
      timeoutMs,
      env: pythonProcessEnv(),
      maxStderrBytes: 16 * 1024,
      onSpawn: (child) => registerInstallChild(handle, child),
    });
    handle.currentChild = null;
    if (result.spawnError) {
      return { ok: false, error: `cannot execute ${python.path} (${result.spawnError.code || result.spawnError.message})` };
    }
    if (result.aborted) return { ok: false, error: 'cancelled' };
    if (result.timedOut) return { ok: false, error: `timed out after ${timeoutMs}ms` };
    if (result.code !== 0) {
      const detail = lastLine(result.stderr) || lastLine(result.stdout);
      return {
        ok: false,
        error: `python -m venv exited with code ${result.code}${detail ? `: ${detail}` : ''}`,
      };
    }
    return { ok: true, error: null };
  }

  async function ensureVenv(handle) {
    const expected = venvPythonPath(venvDir);
    if (isExecutableFile(expected)) {
      logger.info(`[paimon] reusing venv at ${venvDir}`);
      return expected;
    }

    await ensureDataDir();
    throwIfCancelled(handle);
    let python = await basePython();
    const excluded = [];
    let lastError = null;

    for (let attempt = 0; attempt < 5; attempt += 1) {
      throwIfCancelled(handle);
      if (attempt > 0) {
        // Drop the half-built venv before retrying with another interpreter.
        await rm(venvDir, { recursive: true, force: true, maxRetries: 3 }).catch(() => {});
      }
      const created = await createVenv(python, handle);
      throwIfCancelled(handle);
      if (created.ok && isExecutableFile(expected)) {
        logger.info(`[paimon] created venv at ${venvDir} with ${python.path} (Python ${python.version})`);
        return expected;
      }
      lastError = created.error || 'venv python was not created';
      logger.warn(`[paimon] create venv with ${python.path} failed: ${lastError}`);
      if (python.source === 'config') {
        throw new Error(`create venv: ${lastError} (configured python.pythonPath: ${python.path})`);
      }
      excluded.push(python.path);
      let next;
      try {
        next = await findPythonInterpreter(excluded);
      } catch {
        throw new Error(`create venv: ${lastError}; no other Python 3 interpreter is available`);
      }
      logger.warn(`[paimon] retrying venv creation with ${next.path}`);
      python = next;
    }
    throw new Error(`create venv: ${lastError || 'failed'}`);
  }

  async function ensurePip(venvPython, handle) {
    if (isExecutableFile(venvPipPath(venvDir))) return;
    const result = await runProcess({
      command: venvPython,
      args: ['-m', 'ensurepip', '--upgrade', '--default-pip'],
      timeoutMs: venvTimeoutMs(),
      env: pipProcessEnv(),
      maxStderrBytes: 8 * 1024,
      onSpawn: (child) => registerInstallChild(handle, child),
    });
    handle.currentChild = null;
    if (result.code !== 0 || result.spawnError || result.timedOut) {
      logger.warn(
        `[paimon] ensurepip failed (${firstLine(result.stderr) || 'unknown reason'}); trying "python -m pip"`,
      );
    }
  }

  async function runPipInstall(handle, venvPython, version) {
    const pipBinary = venvPipPath(venvDir);
    const usePipBinary = isExecutableFile(pipBinary);
    const command = usePipBinary ? pipBinary : venvPython;
    const flags = ['install', '--disable-pip-version-check', '--no-input', `pypaimon==${version}`];
    const args = usePipBinary ? flags : ['-m', 'pip', ...flags];
    const appendLog = (chunk) => {
      handle.logTail.push(chunk);
      installJob.log = handle.logTail.text();
    };

    logger.info(
      `[paimon] installing pypaimon ${version} into ${venvDir} (timeout ${cfg.installTimeoutMs}ms)`,
    );

    const result = await runProcess({
      command,
      args,
      timeoutMs: cfg.installTimeoutMs,
      env: pipProcessEnv(),
      maxStdoutBytes: 1024 * 1024,
      maxStderrBytes: 32 * 1024,
      onSpawn: (child) => registerInstallChild(handle, child),
      onStdout: appendLog,
      onStderr: appendLog,
    });
    handle.currentChild = null;
    throwIfCancelled(handle);

    if (result.spawnError) {
      throw new Error(
        `pip install: cannot execute ${command} (${result.spawnError.code || result.spawnError.message})`,
      );
    }
    if (result.timedOut) throw new Error(`pip install: timed out after ${cfg.installTimeoutMs}ms`);
    if (result.code !== 0) {
      const detail = lastLine(result.stderr) || lastLine(result.stdout);
      throw new Error(`pip install: pip exited with code ${result.code}${detail ? `: ${detail}` : ''}`);
    }
    throwIfCancelled(handle);

    installedProbeInvalidate();
    const detected = await probeInstalledVersion(venvPython);
    if (detected.known && detected.version) {
      if (detected.version !== version) {
        logger.warn(
          `[paimon] requested pypaimon ${version} but installed metadata reports ${detected.version}`,
        );
      }
      return detected.version;
    }
    if (detected.known && !detected.version) {
      throw new Error('pip install: pip reported success but pypaimon metadata is not available');
    }
    logger.warn(
      `[paimon] could not verify the installed pypaimon version (${detected.error || 'unknown error'}); trusting pip`,
    );
    return version;
  }

  async function executeInstall(handle, version) {
    throwIfCancelled(handle);
    await ensureDataDir();
    throwIfCancelled(handle);
    const venvPython = await ensureVenv(handle);
    throwIfCancelled(handle);
    await ensurePip(venvPython, handle);
    throwIfCancelled(handle);
    const installedVersion = await runPipInstall(handle, venvPython, version);
    throwIfCancelled(handle);
    try {
      await writeState(installedVersion);
    } catch (error) {
      throw new Error(errorMessage(error));
    }
    // A dispose()/uninstall() may have landed while state.json was being written.
    throwIfCancelled(handle);
    installedProbeInvalidate();
    handle.installedVersion = installedVersion;
  }

  /**
   * Start a pypaimon install in the background. Resolves immediately with the started
   * InstallJob (state "running"); poll installStatus()/status().install for completion.
   * Rejects with Error("install in progress") while another install is running.
   *
   * @param {string} version
   * @returns {Promise<object>} the started InstallJob
   */
  async function install(version) {
    if (disposed) throw new Error('install: runtime is disposed');
    if (activeInstall) throw new Error('install in progress');
    const normalized = normalizeVersion(version);
    if (!normalized) {
      throw new Error('install: invalid pypaimon version (expected a version such as "2.1.0")');
    }

    const startedAt = Date.now();
    const handle = {
      version: normalized,
      cancelled: false,
      currentChild: null,
      logTail: createByteTail(INSTALL_LOG_LIMIT_BYTES),
      installedVersion: null,
    };
    activeInstall = handle;
    installJob = { state: 'running', version: normalized, startedAt, endedAt: null, log: '', error: null };

    // Deliberately not awaited: this is the background install job. Every failure is
    // funnelled into the InstallJob so it can never become an unhandled rejection.
    const background = (async () => {
      try {
        await executeInstall(handle, normalized);
        if (handle.cancelled) {
          const cancellation = new Error('install cancelled');
          cancellation.code = 'INSTALL_CANCELLED';
          throw cancellation;
        }
        installJob.state = 'succeeded';
        installJob.version = handle.installedVersion || normalized;
        installJob.endedAt = Date.now();
        installJob.error = null;
        logger.info(
          `[paimon] installed pypaimon ${installJob.version} in ${installJob.endedAt - startedAt}ms`,
        );
      } catch (error) {
        const cancelled = handle.cancelled || (error && error.code === 'INSTALL_CANCELLED');
        if (cancelled) {
          if (installJob.state === 'running') {
            installJob.state = 'failed';
            installJob.error = 'install cancelled';
            installJob.endedAt = Date.now();
          }
          logger.warn(`[paimon] install of pypaimon ${normalized} cancelled`);
          return;
        }
        installJob.state = 'failed';
        installJob.version = normalized;
        installJob.error = errorMessage(error);
        installJob.endedAt = Date.now();
        logger.error(`[paimon] install of pypaimon ${normalized} failed: ${installJob.error}`);
      } finally {
        handle.currentChild = null;
        if (activeInstall === handle) activeInstall = null;
      }
    })();
    // Guard against any unexpected rejection escaping the try/catch above.
    background.catch((error) => {
      logger.error(`[paimon] install background job error: ${errorMessage(error)}`);
    });

    logger.info(`[paimon] install of pypaimon ${normalized} started`);
    return jobSnapshot();
  }

  /**
   * Synchronous snapshot of the (single) install job, including the live log tail.
   *
   * @returns {object} InstallJob per CONTRACT.md section 2
   */
  function installStatus() {
    return jobSnapshot();
  }

  function cancelActiveInstall(reason) {
    const handle = activeInstall;
    if (!handle) return false;
    handle.cancelled = true;
    if (handle.currentChild) killTree(handle.currentChild, 'SIGKILL');
    if (installJob.state === 'running') {
      installJob.state = 'failed';
      installJob.error = reason;
      installJob.endedAt = Date.now();
    }
    return true;
  }

  /**
   * Remove the private venv and state.json, returning the resulting Status.
   * A running install is cancelled first so its subprocess cannot keep the venv busy.
   *
   * @returns {Promise<object>} Status per CONTRACT.md section 2
   */
  async function uninstall() {
    if (cancelActiveInstall('install cancelled by uninstall')) {
      logger.warn('[paimon] running install cancelled by uninstall');
    }
    try {
      await rm(venvDir, { recursive: true, force: true, maxRetries: 3 });
    } catch (error) {
      throw new Error(`uninstall: could not remove ${venvDir}: ${errorMessage(error)}`);
    }
    await clearState();
    installedProbeInvalidate();
    logger.info(`[paimon] uninstalled pypaimon environment at ${venvDir}`);
    return status();
  }

  // ---- runner invocation -----------------------------------------------------

  function failedRun(message, durationMs, stderr = '') {
    return {
      ok: false,
      error: { type: 'RuntimeError', message, traceback: '' },
      durationMs,
      stderr: tailUtf8(stderr, RUN_STDERR_LIMIT_BYTES),
    };
  }

  /**
   * Invoke `<venvPython> -u <pluginDir>/runner/paimon_runner.py` with one JSON request
   * on stdin and parse the single JSON envelope from stdout.
   *
   * Transport failures (missing venv/runner, crash, non-JSON stdout, timeout, abort)
   * resolve with `{ok:false, error:{type:"RuntimeError", message}, stderr}`; this method
   * never rejects.
   *
   * @param {object} request
   * @param {{ timeoutMs?: number, signal?: AbortSignal|null }} [options]
   * @returns {Promise<object>} RunResult per CONTRACT.md section 2
   */
  async function run(request, options = {}) {
    const startedAt = Date.now();
    const callOptions = options && typeof options === 'object' ? options : {};
    const timeoutMs =
      Number.isFinite(callOptions.timeoutMs) && callOptions.timeoutMs > 0
        ? Math.floor(callOptions.timeoutMs)
        : cfg.requestTimeoutMs;
    const signal = callOptions.signal && typeof callOptions.signal === 'object' ? callOptions.signal : null;
    const fail = (message, stderr = '') => failedRun(message, Date.now() - startedAt, stderr);

    if (!resolvedPluginDir) return fail('run runner: pluginDir is not configured');

    const venvPython = venvPythonPath(venvDir);
    if (!isExecutableFile(venvPython)) {
      return fail(
        `run runner: pypaimon runtime is not installed (venv python missing: ${venvPython}); install a pypaimon version first`,
      );
    }
    const runnerScript = path.join(resolvedPluginDir, 'runner', 'paimon_runner.py');
    if (!existsSync(runnerScript)) {
      return fail(`run runner: runner script not found: ${runnerScript}`);
    }

    try {
      const detected = await detectInstalledVersion(venvPython);
      if (detected.known && !detected.version) {
        return fail(`run runner: pypaimon is not installed in ${venvDir}; install a pypaimon version first`);
      }
    } catch {
      /* fall through: let the runner report its own import failure */
    }

    if (signal && signal.aborted) return fail('run runner: aborted before start');

    let requestJson;
    try {
      requestJson = JSON.stringify(request === undefined || request === null ? {} : request);
    } catch (error) {
      return fail(`run runner: request is not JSON serializable: ${errorMessage(error)}`);
    }
    if (typeof requestJson !== 'string') {
      return fail('run runner: request is not JSON serializable');
    }

    let childRef = null;
    let result;
    try {
      result = await runProcess({
        command: venvPython,
        args: ['-u', runnerScript],
        input: requestJson,
        timeoutMs,
        signal,
        env: pythonProcessEnv(),
        maxStdoutBytes: RUN_STDOUT_LIMIT_BYTES,
        maxStderrBytes: RUN_STDERR_LIMIT_BYTES,
        onSpawn: (child) => {
          childRef = child;
          runChildren.add(child);
        },
      });
    } finally {
      if (childRef) runChildren.delete(childRef);
    }

    const durationMs = Date.now() - startedAt;
    if (result.spawnError) {
      return failedRun(
        `run runner: cannot execute ${venvPython} (${result.spawnError.code || result.spawnError.message})`,
        durationMs,
        result.stderr,
      );
    }
    if (result.aborted) return failedRun('run runner: aborted', durationMs, result.stderr);
    if (result.timedOut) return failedRun(`run runner: timed out after ${timeoutMs}ms`, durationMs, result.stderr);
    if (result.stdoutOverflow) {
      return failedRun(`run runner: output exceeded ${RUN_STDOUT_LIMIT_BYTES} bytes`, durationMs, result.stderr);
    }
    if (result.code !== 0) {
      const signalText = result.signal ? ` (signal ${result.signal})` : '';
      const detail = firstLine(result.stderr);
      return failedRun(
        `run runner: exited with code ${result.code}${signalText}${detail ? `: ${detail}` : ''}`,
        durationMs,
        result.stderr,
      );
    }

    const parsed = parseRunnerEnvelope(result.stdout);
    const stderrTailText = tailUtf8(result.stderr, RUN_STDERR_LIMIT_BYTES);
    if (!parsed.ok) return failedRun(`run runner: ${parsed.error}`, durationMs, result.stderr);

    const envelope = parsed.envelope;
    if (envelope.ok === true) {
      const value = envelope.result === undefined || envelope.result === null ? {} : envelope.result;
      return { ok: true, result: value, durationMs, stderr: stderrTailText };
    }

    const rawError = envelope.error && typeof envelope.error === 'object' ? envelope.error : {};
    const type =
      typeof rawError.type === 'string' && ENVELOPE_ERROR_TYPES.has(rawError.type) ? rawError.type : 'RuntimeError';
    const message =
      typeof rawError.message === 'string' && rawError.message.trim()
        ? rawError.message
        : 'runner reported a failure without a message';
    const tracebackText = typeof rawError.traceback === 'string' ? rawError.traceback : '';
    return {
      ok: false,
      error: { type, message, traceback: tracebackText },
      durationMs,
      stderr: stderrTailText,
    };
  }

  // ---- lifecycle -------------------------------------------------------------

  /**
   * Terminate a running install subprocess (and any in-flight runner child), mark the
   * install job as failed/cancelled, and clear cached discovery/version/probe answers.
   * Subsequent install() calls reject; status()/listVersions() still work.
   *
   * @returns {void}
   */
  function dispose() {
    if (disposed) return;
    disposed = true;
    if (cancelActiveInstall('install cancelled (runtime disposed)')) {
      logger.warn('[paimon] running install cancelled by dispose()');
    }
    for (const child of runChildren) killTree(child, 'SIGKILL');
    runChildren.clear();
    discoveryCache = null;
    versionsCache = null;
    versionsFetch = null;
    installedProbeInvalidate();
  }

  return {
    status,
    listVersions,
    install,
    installStatus,
    uninstall,
    run,
    settings: settingsSnapshot,
    updateSettings,
    effectiveWarehouse,
    dispose,
  };
}
