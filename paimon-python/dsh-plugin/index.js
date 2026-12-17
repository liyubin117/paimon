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
 * Paimon Lake — Host half of the `@apache/dsh-paimon` bundle.
 *
 * Owns one pypaimon environment (a private venv with an installable pypaimon version) and
 * exposes it to three callers through two Host objects:
 *  - the model, through the `paimon`, `pypaimon_runtime`, and `paimon_docs` tools;
 *  - the Client, through the `/paimon` routes served by `lib/routes.js`: the sidebar
 *    documentation panel and the Settings section that manage the environment.
 *
 * The documentation itself is read live from `https://paimon.apache.org` (see
 * `lib/official.js`); nothing is generated at build time.
 *
 * The Python side of every lake operation is `runner/paimon_runner.py`, which speaks one
 * JSON request/response pair over stdio; this file never imports Python itself.
 */

import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { createOfficialDocs } from './lib/official.js';
import { createRuntime, resolveDataDir } from './lib/runtime.js';
import { registerPaimonRoutes } from './lib/routes.js';

/** Required Host service: the tool registry. Routes are optional and injected later. */
export const inject = ['tools'];

/** Absolute directory of this bundle, used to locate `lib/` and `runner/`. */
const PLUGIN_DIR = dirname(fileURLToPath(import.meta.url));

/** Upper bound for the JSON text a tool result carries; larger answers are cut and marked. */
const MAX_RESULT_CHARS = 60_000;
/** Upper bound for a traceback quoted into a tool error, so one failure cannot flood a turn. */
const MAX_TRACEBACK_CHARS = 1_500;
/** Bound on the stderr tail quoted into a runtime failure. */
const MAX_STDERR_CHARS = 1_500;

/** Config defaults; every value is overridable from the bundle row's `config`. */
const CONFIG_DEFAULTS = Object.freeze({
  pythonPath: null,
  dataDir: null,
  /* The whole Apache Paimon documentation is read from the official site at runtime and
   * cached under <dataDir>/docs-cache; there is no bundled copy and no build step. */
  docsBaseUrl: 'https://paimon.apache.org',
  docsVersion: 'master',
  docsCacheDir: null,
  docsCacheTtlMs: 21_600_000,
  docsTimeoutMs: 20_000,
  defaultWarehouse: null,
  defaultDatabase: 'default',
  /* Pinned by default: a tool call can never address another warehouse, so every read and
   * write lands in Settings -> Paimon -> Warehouse. Set false to allow per-call overrides. */
  pinWarehouse: true,
  maxRows: 200,
  requestTimeoutMs: 120_000,
  installTimeoutMs: 900_000,
});


/**
 * Validate and normalize one config value.
 *
 * Cordis reads `Config['~standard']` (the Standard Schema interface), so this plugin needs no
 * schema package — which matters because a linked bundle resolves only `node:` builtins.
 */
export const Config = {
  '~standard': {
    version: 1,
    vendor: 'apache/dsh-paimon',
    /**
     * Normalize the bundle row's config.
     * @param value - raw config from the Loader.
     * @returns `{ value }` with defaults applied, or `{ issues }` describing each violation.
     */
    validate(value) {
      const raw = value !== null && typeof value === 'object' && !Array.isArray(value) ? value : {};
      const issues = [];
      const optionalPath = (key) => {
        const candidate = raw[key];
        if (candidate === undefined || candidate === null) return null;
        if (typeof candidate !== 'string') {
          issues.push({ message: `${key} must be a string path or null`, path: [key] });
          return null;
        }
        return candidate.trim().length === 0 ? null : candidate.trim();
      };
      const boundedInteger = (key, min, max) => {
        const candidate = raw[key];
        if (candidate === undefined || candidate === null) return CONFIG_DEFAULTS[key];
        const parsed = typeof candidate === 'number' ? candidate : Number(candidate);
        if (!Number.isInteger(parsed) || parsed < min || parsed > max) {
          issues.push({ message: `${key} must be an integer from ${min} to ${max}`, path: [key] });
          return CONFIG_DEFAULTS[key];
        }
        return parsed;
      };
      const defaultDatabase = raw.defaultDatabase;
      const database = defaultDatabase === undefined || defaultDatabase === null
        ? CONFIG_DEFAULTS.defaultDatabase
        : typeof defaultDatabase === 'string' && defaultDatabase.trim().length > 0
          ? defaultDatabase.trim()
          : (issues.push({ message: 'defaultDatabase must be a non-empty string', path: ['defaultDatabase'] }), CONFIG_DEFAULTS.defaultDatabase);
      const pinned = raw.pinWarehouse === undefined || raw.pinWarehouse === null
        ? CONFIG_DEFAULTS.pinWarehouse
        : typeof raw.pinWarehouse === 'boolean'
          ? raw.pinWarehouse
          : (issues.push({ message: 'pinWarehouse must be a boolean', path: ['pinWarehouse'] }), CONFIG_DEFAULTS.pinWarehouse);
      const docsBaseUrl = (() => {
        if (raw.docsBaseUrl === undefined || raw.docsBaseUrl === null) return CONFIG_DEFAULTS.docsBaseUrl;
        if (typeof raw.docsBaseUrl !== 'string' || raw.docsBaseUrl.trim().length === 0) {
          issues.push({ message: 'docsBaseUrl must be an absolute http(s) URL', path: ['docsBaseUrl'] });
          return CONFIG_DEFAULTS.docsBaseUrl;
        }
        try {
          const parsed = new URL(raw.docsBaseUrl.trim());
          if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') throw new Error('unsupported protocol');
          return parsed.href.replace(/\/+$/, '');
        } catch {
          issues.push({ message: 'docsBaseUrl must be an absolute http(s) URL', path: ['docsBaseUrl'] });
          return CONFIG_DEFAULTS.docsBaseUrl;
        }
      })();
      const docsVersion = (() => {
        if (raw.docsVersion === undefined || raw.docsVersion === null) return CONFIG_DEFAULTS.docsVersion;
        if (typeof raw.docsVersion !== 'string' || !/^[A-Za-z0-9][A-Za-z0-9._-]{0,31}$/.test(raw.docsVersion.trim())) {
          issues.push({ message: 'docsVersion must be a docs version such as master, 2.1, or 1.4', path: ['docsVersion'] });
          return CONFIG_DEFAULTS.docsVersion;
        }
        return raw.docsVersion.trim();
      })();
      const normalized = {
        pythonPath: optionalPath('pythonPath'),
        dataDir: optionalPath('dataDir'),
        docsBaseUrl,
        docsVersion,
        docsCacheDir: optionalPath('docsCacheDir'),
        docsCacheTtlMs: boundedInteger('docsCacheTtlMs', 60_000, 7 * 24 * 3_600_000),
        docsTimeoutMs: boundedInteger('docsTimeoutMs', 1_000, 120_000),
        defaultWarehouse: optionalPath('defaultWarehouse'),
        defaultDatabase: database,
        pinWarehouse: pinned,
        maxRows: boundedInteger('maxRows', 1, 10_000),
        requestTimeoutMs: boundedInteger('requestTimeoutMs', 1_000, 600_000),
        installTimeoutMs: boundedInteger('installTimeoutMs', 60_000, 3_600_000),
      };
      return issues.length > 0 ? { issues } : { value: normalized };
    },
  },
};

/** A Status value with its install log reduced to a tail, for tool results. */
function trimStatus(status) {
  if (status === null || typeof status !== 'object' || status.install === null || typeof status.install !== 'object') return status;
  return { ...status, install: { ...status.install, log: logTail(status.install.log) } };
}

/** Actions of the `paimon` tool, in discovery order. */
const PAIMON_ACTIONS = [
  'list_databases',
  'list_tables',
  'get_table',
  'create_database',
  'drop_database',
  'create_table',
  'alter_table',
  'drop_table',
  'read',
  'aggregate',
  'write',
  'delete',
  'truncate',
  'list_snapshots',
];

/** Aggregate functions accepted by `aggregate`, in discovery order. */
const AGGREGATE_OPS = ['count', 'countDistinct', 'sum', 'avg', 'min', 'max'];

/** Schema changes accepted by `alter_table`, in discovery order. */
const ALTER_CHANGE_ACTIONS = [
  'add_column',
  'drop_column',
  'rename_column',
  'update_column_type',
  'update_column_comment',
  'update_column_nullability',
  'update_table_comment',
  'set_option',
  'remove_option',
];

/** Chat-card kind per action; the Web conversation renders the generic card from it. */
const ACTION_CARD_KIND = {
  read: 'read',
  aggregate: 'read',
  get_table: 'read',
  list_databases: 'read',
  list_tables: 'read',
  list_snapshots: 'read',
  write: 'edit',
  create_table: 'edit',
  alter_table: 'edit',
  create_database: 'edit',
  truncate: 'delete',
  delete: 'delete',
  drop_table: 'delete',
  drop_database: 'delete',
};

/** Output schema shared by the three tools: a summary plus bounded JSON text. */
const TOOL_OUTPUT_SCHEMA = {
  type: 'object',
  additionalProperties: false,
  required: ['ok', 'action', 'summary'],
  properties: {
    ok: { type: 'boolean', description: 'Whether the operation completed.' },
    action: { type: 'string', description: 'The action that ran.' },
    summary: { type: 'string', description: 'One-line human-readable outcome.' },
    data: {
      type: 'string',
      description: 'JSON text with the operation result; cut and marked when it exceeds the result cap.',
    },
    warehouse: {
      type: 'string',
      description: 'The warehouse this call actually read or wrote, so a deviation is always visible.',
    },
    durationMs: { type: 'number', description: 'Wall time of the underlying operation.' },
    warnings: {
      type: 'array',
      items: { type: 'string' },
      description: 'Recoverable problems worth telling the caller about.',
    },
  },
};

/**
 * Read a non-empty string field.
 * @param value - candidate value.
 * @returns the trimmed string, or `undefined` when absent or blank.
 */
function optionalString(value) {
  return typeof value === 'string' && value.trim().length > 0 ? value.trim() : undefined;
}

/**
 * Validate one required string field.
 * @param input - tool arguments.
 * @param key - field name.
 * @param hint - actionable instruction appended to the failure.
 * @returns the trimmed value.
 * @throws Error when the field is missing or blank.
 */
function requireString(input, key, hint) {
  const value = optionalString(input[key]);
  if (value === undefined) throw new Error(`${key} is required${hint === undefined ? '' : `: ${hint}`}`);
  return value;
}

/**
 * Drop noise from a quoted stderr tail.
 * Interpreter notices (the urllib3 LibreSSL warning on macOS system Python) are not
 * failures and only make an error message harder to read.
 * @param text - raw stderr.
 * @returns the remaining lines, trimmed.
 */
function usefulStderr(text) {
  if (typeof text !== 'string') return '';
  const ignored = [/NotOpenSSLWarning/, /warnings\.warn\(/, /^\/.*site-packages\/urllib3\//, /^WARNING: The directory '.*pip.*' or its parent directory is not owned/];
  return text
    .split('\n')
    .filter((line) => line.trim().length > 0 && !ignored.some((pattern) => pattern.test(line)))
    .join('\n')
    .trim();
}

/**
 * Quote a runner failure as a tool error message.
 * @param failure - runtime RunResult failure.
 * @returns the message shown to the model.
 */
function describeFailure(failure) {
  const parts = [`${failure.error?.type ?? 'RuntimeError'}: ${failure.error?.message ?? 'the pypaimon operation failed'}`];
  const traceback = typeof failure.error?.traceback === 'string' ? failure.error.traceback.trim() : '';
  if (traceback.length > 0) parts.push(traceback.slice(-MAX_TRACEBACK_CHARS));
  const stderr = usefulStderr(failure.stderr);
  if (stderr.length > 0 && traceback.length === 0) parts.push(stderr.slice(-MAX_STDERR_CHARS));
  return parts.join('\n\n');
}

/**
 * Keep the tail of an install log so a tool result carries evidence without the whole pip noise.
 * @param log - full install log.
 * @param lines - how many trailing lines to keep.
 * @returns the tail, prefixed when cut.
 */
function logTail(log, lines = 40) {
  if (typeof log !== 'string' || log.length === 0) return '';
  const all = log.split('\n').filter((line) => line.trim().length > 0);
  const tail = all.slice(-lines).join('\n');
  return all.length > lines ? `…(${all.length - lines} earlier lines omitted)\n${tail}` : tail;
}

/**
 * Serialize a value as bounded JSON text.
 * @param value - JSON value.
 * @param warnings - array that receives the truncation notice.
 * @returns JSON text no longer than {@link MAX_RESULT_CHARS}.
 */
function boundedJson(value, warnings) {
  let text;
  try {
    text = JSON.stringify(value);
  } catch (error) {
    warnings.push(`result could not be serialized: ${error instanceof Error ? error.message : String(error)}`);
    return '{}';
  }
  if (typeof text !== 'string') return 'null';
  if (text.length <= MAX_RESULT_CHARS) return text;
  warnings.push(`result cut at ${MAX_RESULT_CHARS} characters; narrow it with a smaller limit, a projection, or one identifier`);
  return JSON.stringify({
    truncated: true,
    characters: text.length,
    limit: MAX_RESULT_CHARS,
    hint: 'narrow the request (smaller limit, a projection, a filter, or one identifier)',
    preview: text.slice(0, Math.max(0, MAX_RESULT_CHARS - 400)),
  });
}

/**
 * Build one tool result value.
 * @param action - action name.
 * @param summary - one-line outcome.
 * @param data - structured payload.
 * @param extra - optional `{ durationMs, warnings, warehouse }`.
 * @returns the value validated by {@link TOOL_OUTPUT_SCHEMA}.
 */
function toolValue(action, summary, data, extra = {}) {
  const warnings = Array.isArray(extra.warnings) ? [...extra.warnings] : [];
  const value = {
    ok: true,
    action,
    summary,
    data: boundedJson(data, warnings),
  };
  if (typeof extra.warehouse === 'string' && extra.warehouse.length > 0) value.warehouse = extra.warehouse;
  if (Number.isFinite(extra.durationMs)) value.durationMs = extra.durationMs;
  if (warnings.length > 0) value.warnings = warnings;
  return value;
}

/**
 * Render a tool value as the model-facing text block.
 * @param value - the validated tool value.
 * @returns one text content block.
 */
function renderToolValue(value) {
  const warnings = Array.isArray(value.warnings) && value.warnings.length > 0
    ? `\n\nWarnings:\n${value.warnings.map((warning) => `- ${warning}`).join('\n')}`
    : '';
  const warehouse = typeof value.warehouse === 'string' && value.warehouse.length > 0
    ? `\n\nWarehouse: ${value.warehouse}`
    : '';
  return [{ type: 'text', text: `${value.summary}\n\n${value.data}${warehouse}${warnings}` }];
}

/**
 * Describe one lake result for the chat card title.
 * @param action - action name.
 * @returns the card title.
 */
function presentCall(action, args) {
  const target = optionalString(args?.identifier) ?? optionalString(args?.database) ?? '';
  return {
    card: 'generic',
    title: target.length > 0 ? `Paimon · ${action} · ${target}` : `Paimon · ${action}`,
    kind: ACTION_CARD_KIND[action] ?? 'other',
  };
}

/**
 * Resolve the warehouse one call addresses.
 *
 * While the warehouse is pinned (the default), every call addresses the default warehouse
 * from Settings and a per-call `warehouse` argument is ignored with a warning — so no tool
 * call can silently read or write somewhere else. Unpinned mode keeps the legacy order:
 * the call argument first, then Settings, then the bundle config.
 *
 * @param input - tool arguments.
 * @param config - resolved plugin config (with the effective default warehouse).
 * @returns `{ warehouse, warnings }` with the path or URI and the notes to surface.
 * @throws Error when no warehouse can be resolved.
 */
export function resolveWarehouse(input, config) {
  const fromCall = optionalString(input.warehouse);
  const pinned = config.pinWarehouse !== false;
  const fallback = config.defaultWarehouse ?? null;
  const settingHint = 'set it in Settings -> Paimon -> Warehouse (or the bundle config defaultWarehouse)';

  if (!pinned) {
    if (fromCall !== undefined) return { warehouse: fromCall, warnings: [] };
    if (fallback !== null) return { warehouse: fallback, warnings: [] };
    throw new Error(`warehouse is required: pass \`warehouse\` (a local directory or storage URI such as s3://bucket/warehouse) or ${settingHint}`);
  }

  if (fallback !== null) {
    const warnings = fromCall !== undefined && fromCall !== fallback
      ? [`warehouse "${fromCall}" ignored: all paimon calls are pinned to the default warehouse (${fallback}); ${settingHint} to change it, or set pinWarehouse=false to allow per-call overrides`]
      : [];
    return { warehouse: fallback, warnings };
  }
  if (fromCall !== undefined) {
    return {
      warehouse: fromCall,
      warnings: [`no default warehouse is configured, so this call used "${fromCall}"; ${settingHint} to pin every call to one warehouse`],
    };
  }
  throw new Error(`no default warehouse is configured: ${settingHint}. Per-call \`warehouse\` arguments are ignored while the warehouse is pinned (pinWarehouse)`);
}

/**
 * Raise one `alter_table` change: validate it for its kind, then keep only the fields
 * the runner understands so a typo cannot silently disappear.
 * @param change - raw change object from the tool call.
 * @param index - position inside `changes`, used in error messages.
 * @returns the normalized change, ready for the runner.
 * @throws Error when the change kind is unknown or a required field is missing.
 */
function normalizeSchemaChange(change, index) {
  if (change === null || typeof change !== 'object' || Array.isArray(change)) {
    throw new Error(`changes[${index}] must be an object, such as {"action":"add_column","name":"channel","type":"STRING"}`);
  }
  const kind = requireString(change, 'action', `the change kind, one of ${ALTER_CHANGE_ACTIONS.join(', ')}`);
  if (!ALTER_CHANGE_ACTIONS.includes(kind)) {
    throw new Error(`changes[${index}].action "${kind}" is not supported: use one of ${ALTER_CHANGE_ACTIONS.join(', ')}`);
  }
  const normalized = { action: kind };
  const copyString = (key, options = {}) => {
    const { required = true, allowEmpty = false } = options;
    const value = change[key];
    if (value === undefined || value === null) {
      if (required) throw new Error(`changes[${index}].${key} is required for ${kind}`);
      return;
    }
    if (typeof value !== 'string') throw new Error(`changes[${index}].${key} must be a string`);
    const text = allowEmpty ? value : value.trim();
    if (required && !allowEmpty && text.length === 0) throw new Error(`changes[${index}].${key} must be a non-empty string`);
    normalized[key] = text;
  };
  const copyBoolean = (key) => {
    const value = change[key];
    if (value === undefined || value === null) return;
    if (typeof value !== 'boolean') throw new Error(`changes[${index}].${key} must be a boolean`);
    normalized[key] = value;
  };
  switch (kind) {
    case 'add_column':
      copyString('name');
      copyString('type');
      copyString('comment', { required: false, allowEmpty: true });
      copyBoolean('nullable');
      copyBoolean('first');
      copyString('after', { required: false });
      if (normalized.first === true && normalized.after !== undefined) {
        throw new Error(`changes[${index}] cannot set both first and after`);
      }
      break;
    case 'drop_column':
      copyString('name');
      break;
    case 'rename_column':
      copyString('name');
      copyString('newName');
      break;
    case 'update_column_type':
      copyString('name');
      copyString('type');
      copyBoolean('keepNullability');
      break;
    case 'update_column_comment':
      copyString('name');
      copyString('comment', { allowEmpty: true });
      break;
    case 'update_column_nullability':
      copyString('name');
      copyBoolean('nullable');
      if (normalized.nullable === undefined) {
        throw new Error(`changes[${index}].nullable is required and must be a boolean for update_column_nullability`);
      }
      break;
    case 'update_table_comment':
      if (change.comment === undefined) {
        throw new Error(`changes[${index}].comment is required for update_table_comment (use "" to clear it)`);
      }
      if (typeof change.comment !== 'string') throw new Error(`changes[${index}].comment must be a string`);
      normalized.comment = change.comment;
      break;
    case 'set_option': {
      copyString('key');
      const value = change.value;
      if (value === undefined || value === null) throw new Error(`changes[${index}].value is required for set_option`);
      if (typeof value !== 'string' && typeof value !== 'number' && typeof value !== 'boolean') {
        throw new Error(`changes[${index}].value must be a string, number, or boolean`);
      }
      normalized.value = value;
      break;
    }
    case 'remove_option':
      copyString('key');
      break;
    default:
      throw new Error(`changes[${index}].action "${kind}" is not supported`);
  }
  return normalized;
}

/**
 * Build the runner request for one `paimon` action.
 * @param input - validated tool arguments.
 * @param config - resolved plugin config.
 * @returns `{ request, warnings }` with the runner request and warehouse warnings.
 */
function buildRunnerRequest(input, config) {
  const action = input.action;
  const resolved = resolveWarehouse(input, config);
  const request = { op: action, warehouse: resolved.warehouse };
  if (input.catalogOptions !== undefined) {
    if (input.catalogOptions === null || typeof input.catalogOptions !== 'object' || Array.isArray(input.catalogOptions)) {
      throw new Error('catalogOptions must be an object of string options, such as {"metastore": "filesystem"}');
    }
    request.catalogOptions = input.catalogOptions;
  }
  const identifierHint = 'pass identifier as "database.table"';
  if (action === 'list_tables' || action === 'create_database' || action === 'drop_database') {
    request.database = requireString(input, 'database', 'the database name inside the warehouse');
  } else if (action !== 'list_databases') {
    request.identifier = requireString(input, 'identifier', identifierHint);
  }
  if (action === 'create_database') {
    if (input.ignoreIfExists !== undefined) request.ignoreIfExists = input.ignoreIfExists === true;
  }
  if (action === 'drop_database') {
    if (input.ignoreIfNotExists !== undefined) request.ignoreIfNotExists = input.ignoreIfNotExists === true;
    if (input.cascade !== undefined) request.cascade = input.cascade === true;
  }
  if (action === 'drop_table') {
    if (input.ignoreIfNotExists !== undefined) request.ignoreIfNotExists = input.ignoreIfNotExists === true;
  }
  if (action === 'create_table') {
    if (!Array.isArray(input.columns) || input.columns.length === 0) {
      throw new Error('columns is required for create_table: one object per column with name and type, for example {"name":"id","type":"BIGINT"}');
    }
    request.columns = input.columns.map((column) => {
      if (column === null || typeof column !== 'object') throw new Error('each column must be an object with name and type');
      const name = requireString(column, 'name', 'the column name');
      const type = requireString(column, 'type', 'a Paimon SQL type such as BIGINT, STRING, DOUBLE, DATE, TIMESTAMP(3), DECIMAL(10,2)');
      const entry = { name, type };
      if (column.nullable !== undefined) entry.nullable = column.nullable === true;
      if (typeof column.comment === 'string') entry.comment = column.comment;
      return entry;
    });
    if (Array.isArray(input.partitionKeys)) request.partitionKeys = input.partitionKeys.map(String);
    if (Array.isArray(input.primaryKeys)) request.primaryKeys = input.primaryKeys.map(String);
    if (input.tableOptions !== undefined) {
      if (input.tableOptions === null || typeof input.tableOptions !== 'object' || Array.isArray(input.tableOptions)) {
        throw new Error('tableOptions must be an object of string options, such as {"bucket": "1"}');
      }
      request.options = input.tableOptions;
    }
    if (input.ignoreIfExists !== undefined) request.ignoreIfExists = input.ignoreIfExists === true;
  }
  if (action === 'alter_table') {
    if (!Array.isArray(input.changes) || input.changes.length === 0) {
      throw new Error('changes is required for alter_table: a non-empty array such as [{"action":"add_column","name":"channel","type":"STRING"}]');
    }
    if (input.changes.length > 200) {
      throw new Error('changes accepts at most 200 entries per call; split the schema evolution into several calls');
    }
    request.changes = input.changes.map((change, index) => normalizeSchemaChange(change, index));
  }
  if (action === 'read' || action === 'list_snapshots') {
    if (action === 'read' && Array.isArray(input.projection) && input.projection.length > 0) {
      request.projection = input.projection.map(String);
    }
    if (action === 'read' && input.filter !== undefined) {
      if (input.filter === null || typeof input.filter !== 'object' || Array.isArray(input.filter)) {
        throw new Error('filter must be an object: {"op":"eq","field":"dt","value":"2024-01-01"} or {"op":"and","children":[...]}');
      }
      request.filter = input.filter;
    }
    if (action === 'read' && Number.isFinite(input.snapshot)) request.snapshot = Math.trunc(input.snapshot);
    const defaultLimit = action === 'list_snapshots' ? 20 : config.maxRows;
    const requested = Number.isFinite(input.limit) ? Math.trunc(input.limit) : defaultLimit;
    request.limit = Math.min(Math.max(requested, 1), action === 'list_snapshots' ? 1000 : 10_000);
  }
  if (action === 'aggregate') {
    if (Number.isFinite(input.snapshot)) request.snapshot = Math.trunc(input.snapshot);
    if (input.filter !== undefined) {
      if (input.filter === null || typeof input.filter !== 'object' || Array.isArray(input.filter)) {
        throw new Error('filter must be an object: {"op":"eq","field":"dt","value":"2024-01-01"} or {"op":"and","children":[...]}');
      }
      request.filter = input.filter;
    }
    if (!Array.isArray(input.aggregations) || input.aggregations.length === 0) {
      throw new Error('aggregations is required for aggregate: a non-empty array such as [{"op":"count"}] or [{"op":"sum","field":"amount","as":"total"}]');
    }
    if (input.aggregations.length > 40) {
      throw new Error('aggregations accepts at most 40 entries per call; split the statistics into several calls');
    }
    request.aggregations = input.aggregations.map((aggregate, index) => {
      if (aggregate === null || typeof aggregate !== 'object' || Array.isArray(aggregate)) {
        throw new Error(`aggregations[${index}] must be an object such as {"op":"sum","field":"amount","as":"total"}`);
      }
      const entry = { op: requireString(aggregate, 'op', `one of ${AGGREGATE_OPS.join(', ')}`) };
      if (aggregate.field !== undefined && aggregate.field !== null) {
        entry.field = requireString(aggregate, 'field', 'a column name, or omit it for count(*)');
      }
      if (aggregate.as !== undefined && aggregate.as !== null) {
        entry.as = requireString(aggregate, 'as', 'the result column this aggregate is reported under');
      }
      return entry;
    });
    if (Array.isArray(input.groupBy) && input.groupBy.length > 0) request.groupBy = input.groupBy.map(String);
    if (input.orderBy !== undefined && input.orderBy !== null) {
      if (typeof input.orderBy !== 'object' || Array.isArray(input.orderBy)) {
        throw new Error('orderBy must be an object: {"field":"count","direction":"desc"}');
      }
      const field = requireString(input.orderBy, 'field', 'a grouped column or an aggregate alias');
      const direction = typeof input.orderBy.direction === 'string' ? input.orderBy.direction.trim().toLowerCase() : 'desc';
      if (direction !== 'asc' && direction !== 'desc') throw new Error('orderBy.direction must be "asc" or "desc"');
      request.orderBy = { field, direction };
    }
    const requested = Number.isFinite(input.limit) ? Math.trunc(input.limit) : 1_000;
    request.limit = Math.min(Math.max(requested, 1), 10_000);
  }
  if (action === 'write') {
    if (!Array.isArray(input.rows) || input.rows.length === 0) {
      throw new Error('rows is required for write: an array of objects keyed by column name, for example [{"id":1,"name":"a"}]');
    }
    request.rows = input.rows;
    const mode = optionalString(input.mode) ?? 'append';
    if (mode !== 'append' && mode !== 'overwrite') throw new Error('mode must be "append" or "overwrite"');
    request.mode = mode;
    if (input.overwritePartition !== undefined) {
      if (input.overwritePartition === null || typeof input.overwritePartition !== 'object' || Array.isArray(input.overwritePartition)) {
        throw new Error('overwritePartition must be an object of partition column values, such as {"dt":"2024-01-01"}');
      }
      request.overwritePartition = input.overwritePartition;
    }
    if (input.createIfMissing !== undefined) request.createIfMissing = input.createIfMissing === true;
  }
  if (action === 'delete') {
    if (Array.isArray(input.keys) && input.keys.length > 0) {
      request.keys = input.keys;
    } else if (input.filter !== undefined && input.filter !== null) {
      if (typeof input.filter !== 'object' || Array.isArray(input.filter)) {
        throw new Error('filter must be an object: {"op":"eq","field":"id","value":1}');
      }
      request.filter = input.filter;
    } else {
      throw new Error('delete needs `keys` (one object per row with the primary-key columns) or `filter` naming the rows to remove');
    }
    const requested = Number.isFinite(input.limit) ? Math.trunc(input.limit) : 1_000;
    request.limit = Math.min(Math.max(requested, 1), 1_000);
  }
  return { request, warnings: resolved.warnings };
}

/**
 * Summarize one lake result without depending on the exact runner payload shape.
 * @param action - action name.
 * @param result - the runner result.
 * @returns a one-line summary.
 */
function summarizeLakeResult(action, request, result) {
  const target = request.identifier ?? request.database ?? '';
  switch (action) {
    case 'list_databases': {
      const databases = Array.isArray(result?.databases) ? result.databases : [];
      const shown = databases.slice(0, 8).join(', ');
      return `${databases.length} database${databases.length === 1 ? '' : 's'}${databases.length === 0 ? '' : `: ${shown}${databases.length > 8 ? ', …' : ''}`}`;
    }
    case 'list_tables': {
      const tables = Array.isArray(result?.tables) ? result.tables : [];
      return `${tables.length} table${tables.length === 1 ? '' : 's'} in database ${request.database}`;
    }
    case 'get_table': {
      const columns = Array.isArray(result?.columns) ? result.columns.length : 0;
      const mode = typeof result?.mode === 'string' ? result.mode : 'unknown';
      const snapshots = Number.isFinite(result?.snapshotCount) ? `, ${result.snapshotCount} snapshots` : '';
      return `${target}: ${mode} table, ${columns} column${columns === 1 ? '' : 's'}${snapshots}`;
    }
    case 'create_database':
      return `created database ${request.database}`;
    case 'drop_database':
      return `dropped database ${request.database}`;
    case 'create_table':
      return `created table ${target}`;
    case 'alter_table': {
      const applied = Number.isFinite(result?.appliedChanges)
        ? result.appliedChanges
        : Array.isArray(request.changes) ? request.changes.length : 0;
      const kinds = Array.isArray(result?.changeActions) && result.changeActions.length > 0
        ? ` (${result.changeActions.join(', ')})`
        : '';
      const columns = Array.isArray(result?.columns) ? result.columns.length : 0;
      const schema = Number.isFinite(result?.schemaId) ? `, schema ${result.schemaId}` : '';
      return `altered ${target}: ${applied} change${applied === 1 ? '' : 's'}${kinds}, now ${columns} column${columns === 1 ? '' : 's'}${schema}`;
    }
    case 'drop_table':
      return `dropped table ${target}`;
    case 'read': {
      const rows = Number.isFinite(result?.rowCount) ? result.rowCount : Array.isArray(result?.rows) ? result.rows.length : 0;
      const cut = result?.truncated === true ? ' (truncated; raise limit or narrow the filter)' : '';
      const snapshot = Number.isFinite(result?.snapshotId) ? ` at snapshot ${result.snapshotId}` : '';
      return `read ${rows} row${rows === 1 ? '' : 's'} from ${target}${snapshot}${cut}`;
    }
    case 'aggregate': {
      const groups = Number.isFinite(result?.rowCount) ? result.rowCount : Array.isArray(result?.rows) ? result.rows.length : 0;
      const total = Number.isFinite(result?.totalGroups) ? result.totalGroups : groups;
      const scanned = Number.isFinite(result?.scannedRows) ? result.scannedRows : null;
      const over = scanned === null ? '' : ` over ${scanned} row${scanned === 1 ? '' : 's'}`;
      const grouped = Array.isArray(request.groupBy) && request.groupBy.length > 0
        ? ` by ${request.groupBy.join(', ')}, ${total} group${total === 1 ? '' : 's'}`
        : '';
      const cut = result?.truncated === true ? ` (showing ${groups}; raise limit for more groups)` : '';
      const snapshot = Number.isFinite(result?.snapshotId) ? ` at snapshot ${result.snapshotId}` : '';
      return `aggregated ${target}${over}${grouped}${snapshot}${cut}`;
    }
    case 'write': {
      const written = Number.isFinite(result?.rowCount) ? result.rowCount : Array.isArray(request.rows) ? request.rows.length : 0;
      const mode = request.mode === 'overwrite' ? 'overwrite' : 'append';
      const snapshot = Number.isFinite(result?.snapshotId) ? `, snapshot ${result.snapshotId}` : '';
      return `wrote ${written} row${written === 1 ? '' : 's'} to ${target} (${mode}${snapshot})`;
    }
    case 'delete': {
      const deleted = Number.isFinite(result?.rowCount) ? result.rowCount : 0;
      const snapshot = Number.isFinite(result?.snapshotId) ? `, snapshot ${result.snapshotId}` : '';
      return `deleted ${deleted} row${deleted === 1 ? '' : 's'} from ${target}${snapshot}`;
    }
    case 'truncate':
      return `truncated table ${target}`;
    case 'list_snapshots': {
      const snapshots = Array.isArray(result?.snapshots) ? result.snapshots : [];
      return `${snapshots.length} snapshot${snapshots.length === 1 ? '' : 's'} for ${target}`;
    }
    default:
      return `${action} finished for ${target}`;
  }
}

/**
 * Register the `paimon` tool: the CRUD surface over pypaimon.
 * @param ctx - plugin context.
 * @param deps - `{ runtime, config, effectiveConfig }`.
 */
function registerPaimonTool(ctx, { runtime, config, effectiveConfig }) {
  ctx.effect(() => ctx.tools.register({
    name: 'paimon',
    description: 'Create, read, write, update, and delete Apache Paimon tables through pypaimon, plus their databases, schemas, and snapshots. alter_table evolves a schema (add/drop/rename columns, change types, comments, nullability, and table options) without rewriting existing data files. Every call reads and writes the default warehouse from Settings -> Paimon -> Warehouse: the warehouse is pinned, so a per-call `warehouse` argument is ignored. Append tables keep every written row; primary-key tables merge by key, so writing an existing key updates that record and `delete` removes it. Reads and deletes are bounded and report truncation. Use `aggregate` for counts, sums, averages, min/max, countDistinct and group-by summaries: it returns one row per group (with optional orderBy for top-N), so statistics belong to this tool. Do not write Python, shell, or SQL scripts, and do not spawn a separate engine, to query or profile this lake — every read and every statistic is available through this tool.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['action'],
      properties: {
        action: {
          type: 'string',
          enum: PAIMON_ACTIONS,
          description: 'The operation. list_databases/list_tables/get_table inspect; create_*/alter_table/drop_* change metadata and schemas; read scans rows; aggregate computes counts, sums, averages, min/max and countDistinct with optional groupBy/filter/orderBy; write appends or overwrites; delete removes rows from a primary-key table; truncate empties a table; list_snapshots lists table versions.',
        },
        warehouse: {
          type: 'string',
          description: 'Ignored while the warehouse is pinned (the default): every call reads and writes Settings -> Paimon -> Warehouse. It is used only when the bundle config sets pinWarehouse=false, which restores the per-call override.',
        },
        catalogOptions: {
          type: 'object',
          description: 'Catalog options as string values, such as {"metastore":"filesystem"}. Default: a filesystem catalog at warehouse.',
        },
        database: {
          type: 'string',
          description: 'Database name inside the warehouse. Required for list_tables, create_database, and drop_database.',
        },
        identifier: {
          type: 'string',
          description: 'Table identifier as "database.table". Required for every table action except list_databases.',
        },
        columns: {
          type: 'array',
          description: 'create_table only: the column list in order. Each entry is {"name","type"} with an optional nullable (default true) and comment. type is a Paimon SQL type: BOOLEAN, INT, BIGINT, FLOAT, DOUBLE, DECIMAL(p,s), STRING, VARCHAR(n), DATE, TIMESTAMP(n), TIMESTAMP_LTZ(n), BYTES, ARRAY<...>, MAP<...>, ROW<...>.',
          items: {
            type: 'object',
            additionalProperties: false,
            required: ['name', 'type'],
            properties: {
              name: { type: 'string' },
              type: { type: 'string' },
              nullable: { type: 'boolean' },
              comment: { type: 'string' },
            },
          },
        },
        changes: {
          type: 'array',
          description: 'alter_table only: the schema changes to apply, in order. Each entry needs an action plus that action\'s fields: add_column (name, type, optional comment, nullable, first, after), drop_column (name), rename_column (name, newName), update_column_type (name, type, optional keepNullability), update_column_comment (name, comment), update_column_nullability (name, nullable), update_table_comment (comment; "" clears it), set_option (key, value), remove_option (key). Paimon rejects changes it cannot apply safely: a NOT NULL column added to a table that already holds rows, dropping/renaming/retyping a partition or primary-key column, and changing immutable options. Existing data files are not rewritten; new columns read back as null for old rows.',
          items: {
            type: 'object',
            additionalProperties: false,
            required: ['action'],
            properties: {
              action: { type: 'string', enum: ALTER_CHANGE_ACTIONS },
              name: { type: 'string', description: 'Existing column name (or the new column name for add_column).' },
              newName: { type: 'string', description: 'rename_column only: the replacement name.' },
              type: { type: 'string', description: 'add_column/update_column_type only: a Paimon SQL type such as STRING, BIGINT, DECIMAL(10,2), TIMESTAMP(3).' },
              comment: { type: 'string', description: 'Column or table comment. add_column/update_column_comment/update_table_comment.' },
              nullable: { type: 'boolean', description: 'add_column/update_column_nullability: whether the column accepts nulls.' },
              first: { type: 'boolean', description: 'add_column only: insert the new column first instead of appending it.' },
              after: { type: 'string', description: 'add_column only: insert the new column right after this existing column.' },
              keepNullability: { type: 'boolean', description: 'update_column_type only: keep the current nullability instead of the type string\'s.' },
              key: { type: 'string', description: 'set_option/remove_option: the table option name, such as "bucket" or "write-buffer-size".' },
              value: { type: 'string', description: 'set_option: the option value as a string, such as "4" or "256 MB".' },
            },
          },
        },
        partitionKeys: {
          type: 'array',
          items: { type: 'string' },
          description: 'create_table only: column names that partition the table, such as ["dt"].',
        },
        primaryKeys: {
          type: 'array',
          items: { type: 'string' },
          description: 'create_table only: column names forming the primary key. A primary key makes the table a primary-key table with merge-on-key semantics; omit it for an append table.',
        },
        tableOptions: {
          type: 'object',
          description: 'create_table only: table options as string values, such as {"bucket":"1"} or {"data-evolution.enabled":"true"}. A data-evolution table needs data-evolution.enabled=true, row-tracking.enabled=true, bucket=-1, and no primary key.',
        },
        rows: {
          type: 'array',
          description: 'write only: rows as JSON objects keyed by column name, values encoded per column type (DATE as YYYY-MM-DD, TIMESTAMP as YYYY-MM-DD HH:MM:SS.ssssss, DECIMAL as a string). Missing keys are written as null.',
          items: { type: 'object' },
        },
        mode: {
          type: 'string',
          enum: ['append', 'overwrite'],
          description: 'write only: append (default) adds rows; overwrite replaces the whole table, or only overwritePartition when given.',
        },
        overwritePartition: {
          type: 'object',
          description: 'write with mode=overwrite: replace only this partition, as an object of partition column values such as {"dt":"2024-01-01"}.',
        },
        createIfMissing: {
          type: 'boolean',
          description: 'write only: create the table from the rows when the identifier does not exist yet.',
        },
        projection: {
          type: 'array',
          items: { type: 'string' },
          description: 'read only: columns to return. Omit for all columns. Nested fields use dot notation and MAP keys bracket notation.',
        },
        filter: {
          type: 'object',
          description: 'read/aggregate/delete only: a predicate tree. A leaf is {"op","field","value"} where op is eq, ne, lt, lte, gt, gte, isNull, isNotNull, startsWith, in (with "values") or not; a branch is {"op":"and"|"or","children":[...]} or {"op":"not","children":[one]}. Example: {"op":"and","children":[{"op":"eq","field":"dt","value":"2024-01-01"},{"op":"gt","field":"age","value":30}]}.',
        },
        limit: {
          type: 'integer',
          description: 'read: maximum rows to return (default the config maxRows, at most 10000). aggregate: maximum groups returned (default 1000, at most 10000). delete: maximum rows removed when using filter (default 1000). list_snapshots: maximum snapshots (default 20).',
        },
        snapshot: {
          type: 'integer',
          description: 'read/aggregate only: read the table as of this snapshot id.',
        },
        aggregations: {
          type: 'array',
          description: 'aggregate only: the statistics to compute. Examples: [{"op":"count"}] for a row count, [{"op":"sum","field":"amount","as":"total"},{"op":"avg","field":"amount"}] for money totals, [{"op":"countDistinct","field":"name","as":"users"}]. op is count (row count when field is omitted, non-null count when given), countDistinct, sum, avg, min or max; field names the column; as renames the result column (default <op>_<field>, or count).',
          items: {
            type: 'object',
            additionalProperties: false,
            required: ['op'],
            properties: {
              op: { type: 'string', enum: AGGREGATE_OPS },
              field: { type: 'string', description: 'Column to aggregate; omit it for count(*).' },
              as: { type: 'string', description: 'Result column name; defaults to <op>_<field>, or count.' },
            },
          },
        },
        groupBy: {
          type: 'array',
          items: { type: 'string' },
          description: 'aggregate only: columns to group by, such as ["dt"] or ["dt","category"]. Omit for one overall row.',
        },
        orderBy: {
          type: 'object',
          description: 'aggregate only: order groups by a grouped column or an aggregate alias, such as {"field":"total","direction":"desc"} for a top-N query.',
          additionalProperties: false,
          required: ['field'],
          properties: {
            field: { type: 'string', description: 'A grouped column or an aggregate alias.' },
            direction: { type: 'string', enum: ['asc', 'desc'], description: 'Defaults to desc.' },
          },
        },
        keys: {
          type: 'array',
          items: { type: 'object' },
          description: 'delete only: the rows to remove, one object per row carrying the primary-key columns, such as [{"id":1},{"id":2}].',
        },
        ignoreIfExists: {
          type: 'boolean',
          description: 'create_database/create_table: succeed when the target already exists instead of failing.',
        },
        ignoreIfNotExists: {
          type: 'boolean',
          description: 'drop_database/drop_table: succeed when the target is already absent instead of failing.',
        },
        cascade: {
          type: 'boolean',
          description: 'drop_database only: also drop the tables inside the database.',
        },
      },
    },
    output: {
      schema: TOOL_OUTPUT_SCHEMA,
      render: (_args, value) => renderToolValue(value),
    },
    timeoutMs: config.requestTimeoutMs + 15_000,
    isConcurrencySafe: () => false,
    presentCall: (args) => presentCall(args?.action ?? 'paimon', args),
    async execute(args, exec) {
      const input = args !== null && typeof args === 'object' ? args : {};
      const action = requireString(input, 'action', `one of ${PAIMON_ACTIONS.join(', ')}`);
      if (!PAIMON_ACTIONS.includes(action)) throw new Error(`unknown action "${action}": use one of ${PAIMON_ACTIONS.join(', ')}`);
      const { request, warnings } = buildRunnerRequest({ ...input, action }, effectiveConfig());
      const outcome = await runtime.run(request, { timeoutMs: config.requestTimeoutMs, signal: exec.signal });
      if (!outcome.ok) throw new Error(describeFailure(outcome));
      const summary = summarizeLakeResult(action, request, outcome.result);
      return toolValue(action, summary, outcome.result ?? {}, {
        durationMs: outcome.durationMs,
        warnings,
        warehouse: request.warehouse,
      });
    },
  }), 'paimon: tool paimon');
}

/**
 * Register the `pypaimon_runtime` tool: status, version discovery, install, uninstall.
 * @param ctx - plugin context.
 * @param deps - `{ runtime, config }`.
 */
function registerRuntimeTool(ctx, { runtime, config }) {
  ctx.effect(() => ctx.tools.register({
    name: 'pypaimon_runtime',
    description: 'Manage the pypaimon Python package this plugin runs Paimon operations with: report the environment, list installable versions from PyPI, install one version, or uninstall it. Installing replaces the current version and is required before any table operation works.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['action'],
      properties: {
        action: {
          type: 'string',
          enum: ['status', 'versions', 'install', 'uninstall'],
          description: 'status: current interpreter, venv, and installed pypaimon version. versions: installable versions with the installed one marked. install: install `version` and wait for it. uninstall: remove pypaimon from the venv.',
        },
        version: {
          type: 'string',
          description: 'install only: the exact version to install, as listed by the versions action, for example 2.1.0.',
        },
        refresh: {
          type: 'boolean',
          description: 'versions only: ignore the cached PyPI answer and fetch it again.',
        },
      },
    },
    output: {
      schema: TOOL_OUTPUT_SCHEMA,
      render: (_args, value) => renderToolValue(value),
    },
    timeoutMs: config.installTimeoutMs + 30_000,
    isConcurrencySafe: () => false,
    presentCall: (args) => ({ card: 'generic', title: `Pypaimon · ${args?.action ?? 'runtime'}`, kind: 'execute' }),
    async execute(args, exec) {
      const input = args !== null && typeof args === 'object' ? args : {};
      const action = requireString(input, 'action', 'one of status, versions, install, uninstall');
      if (action === 'status') {
        const status = await runtime.status();
        const pinned = config.pinWarehouse !== false;
        const pinnedStatus = { ...status, config: { ...(status.config ?? {}), pinWarehouse: pinned } };
        const pinNote = pinned
          ? `; warehouse pinned to ${pinnedStatus.config.defaultWarehouse ?? 'no default configured'}`
          : '; warehouse is not pinned (per-call overrides allowed)';
        const summary = status.ready
          ? `pypaimon ${status.pypaimon.version} is ready (python ${status.python.version}, venv ${status.venv.path})${pinNote}`
          : `pypaimon is not ready: ${status.error ?? 'no version installed'}${pinNote}`;
        return toolValue(action, summary, trimStatus(pinnedStatus));
      }
      if (action === 'versions') {
        const versions = await runtime.listVersions({ refresh: input.refresh === true });
        const latest = versions.latest ?? 'unknown';
        const summary = versions.installed === null || versions.installed === undefined
          ? `latest pypaimon is ${latest}; none installed${versions.stale === true ? ' (cached PyPI answer)' : ''}`
          : `pypaimon ${versions.installed} installed; latest is ${latest}${versions.stale === true ? ' (cached PyPI answer)' : ''}`;
        return toolValue(action, summary, versions);
      }
      if (action === 'install') {
        const version = requireString(input, 'version', 'the exact version from the versions action');
        const started = await runtime.install(version);
        const deadline = Date.now() + config.installTimeoutMs;
        let job = started;
        while (job.state === 'running' && Date.now() < deadline) {
          if (exec.signal?.aborted === true) throw new Error('install cancelled');
          await new Promise((resolve) => setTimeout(resolve, 1_000));
          job = runtime.installStatus();
        }
        if (job.state === 'running') {
          const progress = { ...job, log: logTail(job.log) };
          return toolValue(action, `installing pypaimon ${version}; still running after ${Math.round(config.installTimeoutMs / 1000)}s — check status later`, progress);
        }
        if (job.state !== 'succeeded') {
          const tail = String(job.log ?? '').split('\n').slice(-12).join('\n');
          throw new Error(`pypaimon ${version} install failed: ${job.error ?? 'unknown error'}\n\n${tail}`);
        }
        const status = await runtime.status();
        return toolValue(
          action,
          `installed pypaimon ${version}; ${status.ready ? 'table operations are ready' : 'installed version is not importable yet'}`,
          { job: { ...job, log: logTail(job.log) }, status: trimStatus(status) },
        );
      }
      if (action === 'uninstall') {
        const status = await runtime.uninstall();
        return toolValue(action, 'uninstalled pypaimon; table operations are unavailable until a version is installed again', status);
      }
      throw new Error(`unknown action "${action}": use one of status, versions, install, uninstall`);
    },
  }), 'paimon: tool pypaimon_runtime');
}

/**
 * Register the `paimon_docs` tool: the whole Apache Paimon documentation, read live from
 * the official site (the same catalog the sidebar panel shows).
 * @param ctx - plugin context.
 * @param deps - `{ docs }`.
 */
function registerDocsTool(ctx, { docs }) {
  ctx.effect(() => ctx.tools.register({
    name: 'paimon_docs',
    description: 'Browse and read the whole Apache Paimon documentation. It is the official documentation from paimon.apache.org — concepts and storage specs, append tables, primary-key tables, data evolution and multimodal tables, engine integrations (Flink, Spark), CDC ingestion, maintenance, program API, migration, Iceberg compatibility, project guides, learning material, and the PyPaimon guides for catalogs, batch reads and writes, streaming, merge-into, data types, branches and tags, multimodal tables, the CLI, and the Python API. Documents keep the official section and sidebar order; start with the list action (optionally filtered by `query`, `section`, or `limit`), then read one document by slug. The catalog is cached locally after the first call.',
    parameters: {
      type: 'object',
      additionalProperties: false,
      required: ['action'],
      properties: {
        action: {
          type: 'string',
          enum: ['list', 'read'],
          description: 'list: documents with their slug, title, section, group, and official URL. read: the markdown of one document.',
        },
        slug: {
          type: 'string',
          description: 'read only: the document slug from the list action, such as concepts-basic-concepts, engine-flink-create-table, or paimon-python-quick-start.',
        },
        query: {
          type: 'string',
          description: 'list only: keep documents whose slug, title, section, group, or description contains this text (case-insensitive).',
        },
        section: {
          type: 'string',
          description: 'list only: keep documents of one section, e.g. concepts, append-table, primary-key-table, engine-flink, engine-spark, maintenance.',
        },
        limit: {
          type: 'integer',
          description: 'list only: maximum documents to return (default 60, max 200). Narrow with `query`/`section` instead of raising it.',
        },
      },
    },
    output: {
      schema: TOOL_OUTPUT_SCHEMA,
      render: (_args, value) => renderToolValue(value),
    },
    isConcurrencySafe: () => true,
    presentCall: (args) => ({ card: 'generic', title: `Paimon docs · ${args?.slug ?? args?.action ?? 'list'}`, kind: 'read' }),
    async execute(args) {
      const input = args !== null && typeof args === 'object' ? args : {};
      const action = requireString(input, 'action', 'list or read');
      const index = await docs.index();
      if (action === 'list') {
        const query = optionalString(input.query)?.toLowerCase();
        const section = optionalString(input.section)?.toLowerCase();
        const narrowed = query !== undefined || section !== undefined;
        const rawLimit = Number(input.limit);
        const limit = Number.isInteger(rawLimit) && rawLimit > 0 ? Math.min(rawLimit, 200) : 60;
        const matches = index.docs.filter((doc) => (section === undefined || doc.section === section)
          && (query === undefined
            || `${doc.slug} ${doc.title} ${doc.section} ${doc.group ?? ''} ${doc.description ?? ''}`.toLowerCase().includes(query)));
        const items = matches.slice(0, limit).map(({ description, ...rest }) => (narrowed ? { ...rest, description } : rest));
        const filter = section === undefined ? '' : ` in section "${section}"`;
        const scope = matches.length > items.length ? `${items.length} of ${matches.length}` : String(items.length);
        return toolValue(action, `${scope} of ${index.docs.length} Apache Paimon documents${filter}${query === undefined ? '' : ` match "${query}"`}`, {
          source: index.source,
          baseUrl: index.baseUrl,
          version: index.version,
          builtAt: index.builtAt,
          stale: index.stale === true,
          sections: index.sections,
          docs: items,
        });
      }
      if (action === 'read') {
        const slug = requireString(input, 'slug', 'a slug from the list action');
        const document = await docs.read(slug);
        if (document === null) {
          const available = index.docs.length <= 40
            ? index.docs.map((doc) => doc.slug).join(', ')
            : `${index.docs.length} documents; call the list action (optionally with a section or query) to browse them`;
          throw new Error(`no Apache Paimon document with slug "${slug}"; available: ${available}`);
        }
        return toolValue(action, `${document.title} (${document.section}, ${document.markdown.length} characters)`, {
          ...document,
          source: index.source,
          version: index.version,
          absoluteUrl: typeof index.baseUrl === 'string' && typeof document.url === 'string' && document.url.startsWith('/')
            ? `${index.baseUrl}${document.url}`
            : document.url,
        });
      }
      throw new Error(`unknown action "${action}": use list or read`);
    },
  }), 'paimon: tool paimon_docs');
}

/**
 * Register every Host capability of the bundle.
 * @param ctx - plugin context carrying the tool registry.
 * @param rawConfig - the bundle row's config, already validated by {@link Config}.
 */
export function apply(ctx, rawConfig) {
  const config = { ...CONFIG_DEFAULTS, ...(rawConfig ?? {}) };
  const logger = {
    info: (message) => safely(() => ctx.logger?.info?.(`paimon: ${message}`)),
    warn: (message) => safely(() => ctx.logger?.warn?.(`paimon: ${message}`)),
    error: (message) => safely(() => ctx.logger?.error?.(`paimon: ${message}`)),
  };
  const runtime = createRuntime({ config, pluginDir: PLUGIN_DIR, logger });
  /* Tools resolve the warehouse through the runtime, so a Settings change applies to the
   * next call without restarting the plugin: argument first, then Settings, then config. */
  const effectiveConfig = () => ({ ...config, defaultWarehouse: runtime.effectiveWarehouse() });
  /* The documentation is read from the official site, never generated at build time. The
   * catalog and fetched pages are cached under the runtime data directory; deleting that
   * directory only costs one refresh. */
  const docsCacheDir = config.docsCacheDir ?? join(resolveDataDir(config), 'docs-cache');
  const docs = createOfficialDocs({
    baseUrl: config.docsBaseUrl,
    version: config.docsVersion,
    cacheDir: docsCacheDir,
    ttlMs: config.docsCacheTtlMs,
    timeoutMs: config.docsTimeoutMs,
    logger,
  });
  logger.info(`reading Apache Paimon documentation from ${config.docsBaseUrl}/docs/${config.docsVersion}/ (cache ${docsCacheDir})`);
  ctx.effect(() => () => runtime.dispose(), 'paimon: runtime');

  registerPaimonTool(ctx, { runtime, config, effectiveConfig });
  registerRuntimeTool(ctx, { runtime, config });
  registerDocsTool(ctx, { docs });

  /* Routes need the browser carrier; a headless composition simply has no Settings page. */
  ctx.inject(['webServer'], (webCtx) => {
    const webServer = webCtx.webServer;
    const connection = typeof webCtx.get === 'function' ? webCtx.get('connection') : undefined;
    webCtx.effect(
      () => registerPaimonRoutes({ webServer, connection, runtime, docs, logger }),
      'paimon: routes',
    );
  });
}

/**
 * Run one logging call without letting a logger failure break plugin activation.
 * @param operation - the call to run.
 */
function safely(operation) {
  try {
    operation();
  } catch {
    /* logging is best-effort */
  }
}
