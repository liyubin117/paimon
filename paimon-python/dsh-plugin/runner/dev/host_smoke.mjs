#!/usr/bin/env node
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
 * Host-half smoke test for `@apache/dsh-paimon`.
 *
 * Boots the bundle's `apply()` against a fake Host context (a tool registry plus a no-op
 * effect/inject), then drives the registered `paimon` tool exactly as the model would.
 * The venv runtime and the Python runner are the real ones, so every assertion covers
 * index.js -> runtime -> runner/paimon_runner.py -> pypaimon end to end.
 *
 * Usage (from the bundle root, with the plugin venv available):
 *
 *     node runner/dev/host_smoke.mjs
 *
 * The warehouse is a temp directory, so the test never touches Settings -> Warehouse.
 * It needs the pypaimon venv from the DSH data dir (`~/.dsh/paimon/venv`) or `PYTHONPATH`
 * independent install; pass PAIMON_HOST_SMOKE_DATA_DIR to point at another data dir.
 */

import { existsSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { apply } from '../../index.js';

const HERE = dirname(fileURLToPath(import.meta.url));
const PLUGIN_DIR = join(HERE, '..', '..');
const warehouse = mkdtempSync(join(tmpdir(), 'paimon-host-smoke-'));

const passed = [];
const failed = [];

function check(name, condition, detail = '') {
  if (condition) {
    passed.push(name);
    console.log(`  ok   ${name}`);
    return true;
  }
  failed.push({ name, detail });
  console.log(`  FAIL ${name}  ${detail}`);
  return false;
}

function checkEqual(name, actual, expected) {
  return check(name, actual === expected, `expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
}

/** Boot the bundle against a fake Host context and return its tool definitions by name. */
function boot() {
  const registered = new Map();
  const ctx = {
    effect: (fn) => {
      fn();
      return () => {};
    },
    inject: () => {},
    logger: { info: () => {}, warn: () => {}, error: () => {} },
    tools: {
      register: (definition) => {
        registered.set(definition.name, definition);
        return () => {};
      },
    },
  };
  apply(ctx, {
    defaultWarehouse: warehouse,
    // The per-call warehouse must win so the test stays inside its temp directory.
    pinWarehouse: false,
    maxRows: 50,
    requestTimeoutMs: 120_000,
    ...(process.env.PAIMON_HOST_SMOKE_DATA_DIR
      ? { dataDir: process.env.PAIMON_HOST_SMOKE_DATA_DIR }
      : {}),
  });
  return registered;
}

/** Call one tool and return `{ ok, value, error }`. */
async function call(tool, args) {
  try {
    const value = await tool.execute(args, {});
    return { ok: true, value };
  } catch (error) {
    return { ok: false, error };
  }
}

function dataOf(value) {
  try {
    return JSON.parse(value.data);
  } catch {
    return {};
  }
}

async function main() {
  console.log(`plugin   : ${PLUGIN_DIR}`);
  console.log(`warehouse: ${warehouse}`);

  const tools = boot();
  const paimon = tools.get('paimon');
  if (!check('paimon tool is registered', paimon !== undefined)) return 1;
  const actionEnum = paimon.parameters.properties.action.enum;
  check('tool advertises alter_table', actionEnum.includes('alter_table'), JSON.stringify(actionEnum));
  check(
    'tool exposes a changes array',
    paimon.parameters.properties.changes?.type === 'array',
    JSON.stringify(paimon.parameters.properties.changes?.type),
  );

  const base = { warehouse };

  console.log('\n== create + write');
  const database = await call(paimon, { action: 'create_database', database: 'demo', ...base });
  checkEqual('create_database ok', database.ok, true);
  const created = await call(paimon, {
    action: 'create_table',
    identifier: 'demo.events',
    columns: [
      { name: 'dt', type: 'STRING' },
      { name: 'id', type: 'BIGINT' },
      { name: 'amount', type: 'INT' },
    ],
    partitionKeys: ['dt'],
    primaryKeys: ['dt', 'id'],
    tableOptions: { bucket: '1' },
    ...base,
  });
  checkEqual('create_table ok', created.ok, true);
  const written = await call(paimon, {
    action: 'write',
    identifier: 'demo.events',
    rows: [{ dt: '2026-10-01', id: 1, amount: 10 }],
    ...base,
  });
  checkEqual('write ok', written.ok, true);

  console.log('\n== alter_table add_column');
  const altered = await call(paimon, {
    action: 'alter_table',
    identifier: 'demo.events',
    changes: [{ action: 'add_column', name: 'channel', type: 'STRING', comment: 'order channel', after: 'amount' }],
    ...base,
  });
  checkEqual('alter_table ok', altered.ok, true);
  if (altered.ok) {
    const data = dataOf(altered.value);
    check('summary mentions the applied change', /altered demo\.events: 1 change \(add_column\)/.test(altered.value.summary), altered.value.summary);
    checkEqual('result reports one applied change', data.appliedChanges, 1);
    checkEqual('result reports the new schema id', data.schemaId, 1);
    checkEqual(
      'result lists the new column at the requested position',
      Array.isArray(data.columns) ? data.columns.map((column) => column.name).join(',') : '',
      'dt,id,amount,channel',
    );
    checkEqual(
      'new column carries its comment',
      Array.isArray(data.columns) ? data.columns.find((column) => column.name === 'channel')?.comment : undefined,
      'order channel',
    );
    checkEqual('action card kind is edit', paimon.presentCall({ action: 'alter_table', identifier: 'demo.events' }).kind, 'edit');
  }

  const readAfter = await call(paimon, { action: 'read', identifier: 'demo.events', ...base });
  checkEqual('old row reads back with a null channel', readAfter.ok ? dataOf(readAfter.value).rows?.[0]?.channel : 'unreadable', null);

  console.log('\n== aggregate');
  await call(paimon, {
    action: 'write',
    identifier: 'demo.events',
    rows: [
      { dt: '2026-10-01', id: 2, amount: 20, channel: 'web' },
      { dt: '2026-10-02', id: 3, amount: 50, channel: 'app' },
    ],
    ...base,
  });
  const totals = await call(paimon, {
    action: 'aggregate',
    identifier: 'demo.events',
    aggregations: [
      { op: 'count' },
      { op: 'sum', field: 'amount', as: 'total' },
      { op: 'avg', field: 'amount', as: 'avg_amount' },
    ],
    ...base,
  });
  checkEqual('aggregate over the whole table', totals.ok, true);
  if (totals.ok) {
    const data = dataOf(totals.value);
    checkEqual('aggregate scans every row', data.scannedRows, 3);
    checkEqual('aggregate count', data.rows?.[0]?.count, 3);
    checkEqual('aggregate sum', data.rows?.[0]?.total, 80);
    checkEqual('aggregate avg', data.rows?.[0]?.avg_amount, 26.666667);
    check('aggregate summary is one line', /aggregated demo\.events over 3 rows/.test(totals.value.summary), totals.value.summary);
    checkEqual('aggregate card kind is read', paimon.presentCall({ action: 'aggregate', identifier: 'demo.events' }).kind, 'read');
  }
  const perDay = await call(paimon, {
    action: 'aggregate',
    identifier: 'demo.events',
    groupBy: ['dt'],
    aggregations: [{ op: 'count' }, { op: 'sum', field: 'amount', as: 'total' }],
    orderBy: { field: 'total', direction: 'desc' },
    ...base,
  });
  checkEqual('aggregate groupBy ok', perDay.ok, true);
  if (perDay.ok) {
    const rows = dataOf(perDay.value).rows ?? [];
    checkEqual('aggregate groupBy row count', rows.length, 2);
    checkEqual('aggregate groupBy ordering', rows.map((row) => `${row.dt}:${row.total}`).join(','), '2026-10-02:50,2026-10-01:30');
  }
  const filteredAgg = await call(paimon, {
    action: 'aggregate',
    identifier: 'demo.events',
    filter: { op: 'eq', field: 'dt', value: '2026-10-02' },
    aggregations: [{ op: 'count' }],
    ...base,
  });
  checkEqual('aggregate filter ok', filteredAgg.ok, true);
  checkEqual('aggregate filter count', filteredAgg.ok ? dataOf(filteredAgg.value).rows?.[0]?.count : 'unreadable', 1);
  const distinctAgg = await call(paimon, {
    action: 'aggregate',
    identifier: 'demo.events',
    aggregations: [{ op: 'countDistinct', field: 'dt', as: 'days' }],
    ...base,
  });
  checkEqual('aggregate countDistinct', distinctAgg.ok ? dataOf(distinctAgg.value).rows?.[0]?.days : 'unreadable', 2);
  const badSum = await call(paimon, {
    action: 'aggregate',
    identifier: 'demo.events',
    aggregations: [{ op: 'sum', field: 'dt' }],
    ...base,
  });
  checkEqual('sum on a string column rejected', badSum.ok, false);
  check('sum rejection is actionable', /sum\/avg need a numeric column/.test(badSum.error?.message ?? ''), badSum.error?.message);
  const noAggregations = await call(paimon, { action: 'aggregate', identifier: 'demo.events', ...base });
  checkEqual('aggregate without aggregations rejected', noAggregations.ok, false);

  console.log('\n== alter_table schema edits in one call');
  const multi = await call(paimon, {
    action: 'alter_table',
    identifier: 'demo.events',
    changes: [
      { action: 'rename_column', name: 'amount', newName: 'total' },
      { action: 'update_column_type', name: 'total', type: 'BIGINT' },
      { action: 'update_column_comment', name: 'total', comment: 'order total' },
      { action: 'update_column_nullability', name: 'channel', nullable: true },
      { action: 'update_table_comment', comment: 'smoke table' },
      { action: 'set_option', key: 'write-buffer-size', value: '64 MB' },
    ],
    ...base,
  });
  checkEqual('multi-change alter_table ok', multi.ok, true);
  if (multi.ok) {
    const data = dataOf(multi.value);
    checkEqual('multi-change appliedChanges', data.appliedChanges, 6);
    checkEqual('multi-change changeActions', Array.isArray(data.changeActions) ? data.changeActions.join(',') : '', 'rename_column,update_column_type,update_column_comment,update_column_nullability,update_table_comment,set_option');
    const columns = Array.isArray(data.columns) ? data.columns : [];
    checkEqual('renamed + retyped column', `${columns.find((c) => c.name === 'total')?.type}`, 'BIGINT');
    checkEqual('updated column comment', columns.find((c) => c.name === 'total')?.comment, 'order total');
  }
  const tableAfter = await call(paimon, { action: 'get_table', identifier: 'demo.events', ...base });
  checkEqual('table comment persisted', tableAfter.ok ? dataOf(tableAfter.value)?.options?.['write-buffer-size'] : undefined, '64 MB');
  checkEqual('get_table still reads after schema evolution', tableAfter.ok, true);

  console.log('\n== drop_column + remove_option');
  const dropped = await call(paimon, {
    action: 'alter_table',
    identifier: 'demo.events',
    changes: [{ action: 'drop_column', name: 'channel' }, { action: 'remove_option', key: 'write-buffer-size' }],
    ...base,
  });
  checkEqual('drop_column ok', dropped.ok, true);
  const finalTable = await call(paimon, { action: 'get_table', identifier: 'demo.events', ...base });
  const finalColumns = finalTable.ok ? dataOf(finalTable.value).columns.map((column) => column.name) : [];
  checkEqual('dropped column is gone', finalColumns.includes('channel'), false);
  checkEqual(
    'option removed',
    finalTable.ok ? dataOf(finalTable.value).options['write-buffer-size'] : 'unreadable',
    undefined,
  );

  console.log('\n== host-side validation');
  const noChanges = await call(paimon, { action: 'alter_table', identifier: 'demo.events', changes: [], ...base });
  checkEqual('empty changes rejected', noChanges.ok, false);
  check('empty changes message is actionable', /changes is required for alter_table/.test(noChanges.error?.message ?? ''), noChanges.error?.message);
  const unknownKind = await call(paimon, { action: 'alter_table', identifier: 'demo.events', changes: [{ action: 'frobnicate', name: 'x' }], ...base });
  checkEqual('unknown change kind rejected', unknownKind.ok, false);
  check('unknown kind names the vocabulary', /add_column/.test(unknownKind.error?.message ?? ''), unknownKind.error?.message);
  const missingType = await call(paimon, { action: 'alter_table', identifier: 'demo.events', changes: [{ action: 'add_column', name: 'x' }], ...base });
  checkEqual('add_column without type rejected', missingType.ok, false);
  check('missing type message names the field', /changes\[0\]\.type is required/.test(missingType.error?.message ?? ''), missingType.error?.message);
  const bothMove = await call(paimon, { action: 'alter_table', identifier: 'demo.events', changes: [{ action: 'add_column', name: 'x', type: 'INT', first: true, after: 'id' }], ...base });
  checkEqual('first + after rejected', bothMove.ok, false);
  const nullabilityWithoutFlag = await call(paimon, { action: 'alter_table', identifier: 'demo.events', changes: [{ action: 'update_column_nullability', name: 'total' }], ...base });
  checkEqual('update_column_nullability without nullable rejected', nullabilityWithoutFlag.ok, false);

  console.log('\n== runner-side schema rules');
  const dropKey = await call(paimon, {
    action: 'alter_table',
    identifier: 'demo.events',
    changes: [{ action: 'drop_column', name: 'id' }],
    ...base,
  });
  checkEqual('dropping a primary-key column fails', dropKey.ok, false);
  check('primary-key failure is a ValidationError', /ValidationError/.test(dropKey.error?.message ?? ''), dropKey.error?.message);
  const dropMissing = await call(paimon, {
    action: 'alter_table',
    identifier: 'demo.events',
    changes: [{ action: 'drop_column', name: 'nope' }],
    ...base,
  });
  checkEqual('dropping a missing column fails', dropMissing.ok, false);
  check('missing column failure is a ValidationError', /ValidationError/.test(dropMissing.error?.message ?? ''), dropMissing.error?.message);
  const missingTable = await call(paimon, {
    action: 'alter_table',
    identifier: 'demo.absent',
    changes: [{ action: 'add_column', name: 'x', type: 'INT' }],
    ...base,
  });
  checkEqual('altering a missing table fails', missingTable.ok, false);
  check('missing table is reported clearly', /does not exist/.test(missingTable.error?.message ?? ''), missingTable.error?.message);

  return failed.length === 0 ? 0 : 1;
}

let code;
try {
  code = await main();
} catch (error) {
  console.error('\nHOST SMOKE HARNESS ERROR');
  console.error(error);
  code = 1;
} finally {
  if (code === 0 && !process.env.PAIMON_HOST_SMOKE_KEEP) {
    rmSync(warehouse, { recursive: true, force: true });
  } else {
    console.log(`\nwarehouse kept for inspection: ${warehouse}`);
  }
}

console.log(`\n${passed.length} checks passed, ${failed.length} failed`);
if (failed.length > 0) {
  for (const { name, detail } of failed) console.log(`  FAILED: ${name}  ${detail}`);
}
console.log(failed.length === 0 ? 'ALL GREEN' : 'FAILURES');
process.exit(code);
