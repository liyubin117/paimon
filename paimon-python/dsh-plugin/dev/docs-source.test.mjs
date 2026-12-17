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
 * dev/docs-source.test.mjs — `node:test` harness for the live documentation source.
 *
 * Covers the pure parsers against saved pages from the real site, the catalog crawler /
 * cache / reader against a small offline fake site, and one live run against
 * paimon.apache.org (the live test needs network access).
 *
 * Run from the plugin directory:  node --test dev/docs-source.test.mjs
 * Run from the repository root:   node --test paimon-python/dsh-plugin/dev/docs-source.test.mjs
 */

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';

import { createOfficialDocs } from '../lib/official.js';
import { parseSidebar, parseSitemap, parseVersions, slugify } from '../lib/sidebar.js';

const SITE = 'https://paimon.apache.org';
const DOCS_ROOT = `${SITE}/docs/master/`;
const SLUG_PATTERN = /^[a-z0-9][a-z0-9-]{0,63}$/;

/**
 * Read one saved live-site fixture.
 * @param name - file name under dev/fixtures.
 * @returns the file text.
 */
function fixture(name) {
  return readFileSync(new URL(`./fixtures/${name}`, import.meta.url), 'utf8');
}

/** The 15 official top-level sections of the live master sidebar, in official order. */
const LIVE_SECTION_LABELS = [
  'Concepts', 'Append Table', 'Primary-Key Table', 'Multimodal Table', 'Engine Flink',
  'Engine Spark', 'PyPaimon & AI', 'Ecosystem', 'CDC Ingestion', 'Maintenance', 'Program API',
  'Migration', 'Iceberg Compatibility', 'Project', 'Learn Paimon',
];

/**
 * Create a temporary directory and remove it when the test finishes.
 * @param t - node:test context.
 * @returns the directory path.
 */
async function tempDir(t) {
  const dir = await mkdtemp(path.join(os.tmpdir(), 'paimon-docs-test-'));
  t.after(async () => {
    await rm(dir, { recursive: true, force: true });
  });
  return dir;
}

// ---------------------------------------------------------------------------
// Offline fake site used by the createOfficialDocs tests
// ---------------------------------------------------------------------------

/** Sidebar tree every fake page renders (the real site renders the active subtree). */
const FAKE_SIDEBAR = [
  {
    label: 'Concepts',
    href: '/docs/master/concepts/',
    kind: 'category',
    children: [
      {
        label: 'Core Concepts',
        href: '/docs/master/concepts/basic-concepts',
        kind: 'category',
        children: [
          { label: 'Basic Concepts', href: '/docs/master/concepts/basic-concepts' },
          { label: 'Concurrency Control', href: '/docs/master/concepts/concurrency-control' },
        ],
      },
      {
        label: 'Catalog & Metadata',
        href: '/docs/master/concepts/catalog',
        kind: 'category',
        children: [
          { label: 'Catalog', href: '/docs/master/concepts/catalog' },
          { label: 'Data Types', href: '/docs/master/concepts/data-types' },
        ],
      },
      {
        label: 'REST Catalog',
        href: '/docs/master/concepts/rest/',
        kind: 'category',
        children: [
          {
            label: 'Authentication',
            href: '/docs/master/concepts/rest/bear',
            kind: 'category',
            children: [
              { label: 'Bearer Token', href: '/docs/master/concepts/rest/bear' },
              { label: 'DLF Token', href: '/docs/master/concepts/rest/dlf' },
            ],
          },
          { label: 'Tables', href: '/docs/master/concepts/rest/tables' },
        ],
      },
    ],
  },
  {
    label: 'Append Table',
    href: '/docs/master/append-table/',
    kind: 'category',
    children: [
      { label: 'Bucketed', href: '/docs/master/append-table/bucketed' },
      { label: 'Streaming', href: '/docs/master/append-table/streaming' },
    ],
  },
  {
    label: 'Engine Flink',
    href: '/docs/master/flink/',
    kind: 'category',
    children: [
      { label: 'Quick Start', href: '/docs/master/flink/quick-start' },
    ],
  },
];

/** Page titles/bodies for the fake site; the sidebar is rendered on every page. */
const FAKE_PAGES = {
  '/docs/master/': { title: 'Apache Paimon', body: '<p>Welcome to the Paimon documentation.</p>' },
  '/docs/master/concepts/': { title: 'Concepts', body: '<p>Core concepts of Paimon.</p>' },
  '/docs/master/concepts/basic-concepts': {
    title: 'Basic Concepts',
    body: '<p>Intro text for basics.</p><h2>Details</h2><p>A table has snapshots.</p>'
      + '<pre><code class="language-bash">echo hi</code></pre>',
  },
  '/docs/master/concepts/concurrency-control': {
    title: 'Concurrency Control',
    body: '<p>Optimistic concurrency control.</p>',
  },
  '/docs/master/concepts/catalog': { title: 'Catalog', body: '<p>Catalogs organize tables.</p>' },
  '/docs/master/concepts/data-types': { title: 'Data Types', body: '<p>Paimon data types.</p>' },
  '/docs/master/concepts/rest/': { title: 'REST Catalog', body: '<p>The REST catalog.</p>' },
  '/docs/master/concepts/rest/bear': { title: 'Bearer Token', body: '<p>Bearer authentication.</p>' },
  '/docs/master/concepts/rest/dlf': { title: 'DLF Token', body: '<p>DLF authentication.</p>' },
  '/docs/master/concepts/rest/tables': { title: 'Tables', body: '<p>REST table categories.</p>' },
  '/docs/master/concepts/rest/semantic-views': {
    title: 'Semantic Views',
    body: '<p>Semantic views over REST.</p>',
  },
  '/docs/master/append-table/': { title: 'Append Table', body: '<p>Append tables.</p>' },
  '/docs/master/append-table/bucketed': { title: 'Bucketed', body: '<p>Bucketed append tables.</p>' },
  '/docs/master/append-table/streaming': { title: 'Streaming', body: '<p>Streaming append tables.</p>' },
  '/docs/master/flink/': { title: 'Engine Flink', body: '<p>Flink integration.</p>' },
  '/docs/master/flink/quick-start': { title: 'Quick Start', body: '<p>Flink quick start.</p>' },
  '/docs/master/flink/procedures/permissions': { title: 'Permissions', body: '<p>Permissions.</p>' },
  '/docs/master/versions': { title: 'Versions', body: '<p>Available versions.</p>' },
};

/** Sitemap of the fake site (includes the `search` page, which must be skipped). */
const FAKE_SITEMAP_URLS = [
  `${DOCS_ROOT}search`,
  `${DOCS_ROOT}append-table/`,
  `${DOCS_ROOT}append-table/bucketed`,
  `${DOCS_ROOT}append-table/streaming`,
  `${DOCS_ROOT}concepts/`,
  `${DOCS_ROOT}concepts/basic-concepts`,
  `${DOCS_ROOT}concepts/catalog`,
  `${DOCS_ROOT}concepts/concurrency-control`,
  `${DOCS_ROOT}concepts/data-types`,
  `${DOCS_ROOT}concepts/rest/`,
  `${DOCS_ROOT}concepts/rest/bear`,
  `${DOCS_ROOT}concepts/rest/dlf`,
  `${DOCS_ROOT}concepts/rest/semantic-views`,
  `${DOCS_ROOT}concepts/rest/tables`,
  `${DOCS_ROOT}flink/`,
  `${DOCS_ROOT}flink/quick-start`,
  `${DOCS_ROOT}flink/procedures/permissions`,
  `${DOCS_ROOT}versions`,
  DOCS_ROOT,
];

/**
 * Render one fake sidebar item as Docusaurus-like markup.
 * @param item - `{ label, href, kind, children }`.
 * @returns the `<li>` markup.
 */
function renderItem(item) {
  const kind = item.kind ?? 'doc';
  const children = item.children ?? [];
  const link = kind === 'category'
    ? `<a class="categoryLink_hash menu__link menu__link--sublist" href="${item.href}">`
      + `<span class="categoryLinkLabel_hash">${item.label}</span></a>`
    : `<a class="menu__link" href="${item.href}"><span class="linkLabel_hash">${item.label}</span></a>`;
  const head = kind === 'category' ? `<div class="menu__list-item-collapsible">${link}</div>` : link;
  const list = children.length === 0
    ? ''
    : `<ul class="menu__list">${children.map(renderItem).join('')}</ul>`;
  return `<li>${head}${list}</li>`;
}

/**
 * Render a full fake page: version dropdown + docs sidebar + one fake article.
 * @param urlPath - page path (looked up in {@link FAKE_PAGES}).
 * @returns the HTML.
 */
function renderPage(urlPath) {
  const page = FAKE_PAGES[urlPath] ?? { title: 'Unknown', body: '<p>Unknown page.</p>' };
  return `<!doctype html><html><head><title>${page.title}</title></head><body>`
    + '<div class="navbar"><div class="dropdown"><a href="#" class="navbar__link">2.2-SNAPSHOT</a>'
    + '<ul class="dropdown__menu">'
    + '<li><a href="https://paimon.apache.org/docs/master" class="dropdown__link">master (2.2-SNAPSHOT)</a></li>'
    + '<li><a href="https://paimon.apache.org/docs/2.1" class="dropdown__link">2.1 (stable)</a></li>'
    + '</ul></div></div>'
    + '<nav aria-label="Docs sidebar" class="menu"><ul class="theme-doc-sidebar-menu menu__list">'
    + `${FAKE_SIDEBAR.map(renderItem).join('')}</ul></nav>`
    + `<main><article class="theme-doc-markdown"><h1>${page.title}</h1>${page.body}</article></main>`
    + '</body></html>';
}

/**
 * Build the fake fetch implementation for the offline site.
 * @param options - `{ calls, failing }`; `failing` holds URLs that answer HTTP 503.
 * @returns the fetch function.
 */
function fakeFetch({ calls = [], failing = new Set() } = {}) {
  return async (url) => {
    calls.push(url);
    if (failing.has(url)) {
      return { ok: false, status: 503, url, text: async () => '' };
    }
    if (url === `${DOCS_ROOT}sitemap.xml`) {
      const body = '<?xml version="1.0" encoding="UTF-8"?><urlset>'
        + FAKE_SITEMAP_URLS.map((loc) => `<url><loc>${loc}</loc></url>`).join('')
        + '</urlset>';
      return { ok: true, status: 200, url, text: async () => body };
    }
    if (!url.startsWith(DOCS_ROOT)) {
      return { ok: false, status: 404, url, text: async () => '' };
    }
    const urlPath = new URL(url).pathname;
    if (!(urlPath in FAKE_PAGES)) {
      return { ok: false, status: 404, url, text: async () => '' };
    }
    return { ok: true, status: 200, url, text: async () => renderPage(urlPath) };
  };
}

/**
 * Build the fake site catalog once and cache it on disk.
 * @param dir - cache directory.
 * @returns `{ calls, catalog }`.
 */
async function buildFakeCatalog(dir) {
  const calls = [];
  const docs = createOfficialDocs({
    baseUrl: SITE,
    version: 'master',
    cacheDir: dir,
    ttlMs: 3_600_000,
    docTtlMs: 3_600_000,
    timeoutMs: 5_000,
    logger: {},
    fetchImpl: fakeFetch({ calls }),
  });
  const catalog = await docs.index();
  return { calls, catalog, docs };
}

// ---------------------------------------------------------------------------
// 1. parseSidebar
// ---------------------------------------------------------------------------

test('parseSidebar reads the live docs sidebar tree', () => {
  const rootItems = parseSidebar(fixture('master-root.html'));
  assert.equal(rootItems.length, LIVE_SECTION_LABELS.length);
  assert.deepEqual(rootItems.map((item) => item.label), LIVE_SECTION_LABELS);
  for (const item of rootItems) {
    assert.equal(item.kind, 'category');
    assert.match(item.href, /^\/docs\/master\/[a-z0-9-]+\/$/);
    assert.deepEqual(item.children, [], 'the collapsed root page renders no children');
  }
  assert.deepEqual(
    rootItems.map((item) => item.href),
    [
      '/docs/master/concepts/',
      '/docs/master/append-table/',
      '/docs/master/primary-key-table/',
      '/docs/master/multimodal-table/',
      '/docs/master/flink/',
      '/docs/master/spark/',
      '/docs/master/pypaimon/',
      '/docs/master/ecosystem/',
      '/docs/master/cdc-ingestion/',
      '/docs/master/maintenance/',
      '/docs/master/program-api/',
      '/docs/master/migration/',
      '/docs/master/iceberg/',
      '/docs/master/project/',
      '/docs/master/learn-paimon/',
    ],
    'hrefs follow the URL path, not the display label',
  );

  const categoryItems = parseSidebar(fixture('master-concepts-catalog.html'));
  const concepts = categoryItems.find((item) => item.label === 'Concepts');
  assert.ok(concepts !== undefined);
  assert.equal(concepts.href, '/docs/master/concepts/');
  assert.deepEqual(
    concepts.children.map((item) => item.label),
    ['Core Concepts', 'Catalog & Metadata', 'REST Catalog', 'Storage Specification'],
  );
  assert.ok(concepts.children.every((item) => item.kind === 'category'));

  const catalogAndMetadata = concepts.children.find((item) => item.label === 'Catalog & Metadata');
  assert.deepEqual(
    catalogAndMetadata.children.map((item) => item.label),
    ['Catalog', 'Data Types', 'Views', 'Functions', 'System Tables'],
    'children keep the official order',
  );
  assert.deepEqual(
    catalogAndMetadata.children.map((item) => item.href),
    [
      '/docs/master/concepts/catalog',
      '/docs/master/concepts/data-types',
      '/docs/master/concepts/views',
      '/docs/master/concepts/functions',
      '/docs/master/concepts/system-tables',
    ],
  );
  assert.ok(catalogAndMetadata.children.every((item) => item.kind === 'doc'));

  const coreConcepts = concepts.children.find((item) => item.label === 'Core Concepts');
  assert.deepEqual(coreConcepts.children.map((item) => item.label), ['Basic Concepts', 'Concurrency Control']);

  assert.deepEqual(parseSidebar('<html><body><p>no sidebar</p></body></html>'), []);
});

// ---------------------------------------------------------------------------
// 2. parseVersions
// ---------------------------------------------------------------------------

test('parseVersions reads the docs-version dropdown', () => {
  const versions = parseVersions(fixture('master-root.html'));
  const byVersion = new Map(versions.map((item) => [item.version, item]));
  assert.ok(byVersion.has('master'));
  assert.ok(byVersion.has('2.1'));
  assert.ok(byVersion.has('2.0'));
  assert.ok(byVersion.has('1.4'));
  assert.equal(byVersion.get('master').label, 'master (2.2-SNAPSHOT)');
  assert.equal(byVersion.get('master').url, 'https://paimon.apache.org/docs/master');
  assert.equal(byVersion.get('2.1').label, '2.1 (stable)');
  assert.equal(new Set(versions.map((item) => item.version)).size, versions.length);
  assert.deepEqual(parseVersions('<html><body></body></html>'), []);
});

// ---------------------------------------------------------------------------
// 3. parseSitemap + slugify
// ---------------------------------------------------------------------------

test('parseSitemap reads every sitemap loc', () => {
  const urls = parseSitemap(fixture('master-sitemap.xml'));
  assert.equal(urls.length, 222);
  assert.ok(urls.includes('https://paimon.apache.org/docs/master/concepts/rest/semantic-views'));
  assert.ok(urls.includes(DOCS_ROOT));
  assert.equal(new Set(urls).size, urls.length);

  const inline = '<?xml version="1.0" encoding="UTF-8"?><urlset>'
    + '<url><loc>https://example.org/docs/a&amp;b</loc></url>'
    + '<url><loc>  https://example.org/docs/c  </loc></url>'
    + '<url><loc>https://example.org/docs/c</loc></url>'
    + '</urlset>';
  assert.deepEqual(parseSitemap(inline), ['https://example.org/docs/a&b', 'https://example.org/docs/c']);
  assert.deepEqual(parseSitemap(''), []);
});

test('slugify produces bounded lowercase slugs', () => {
  assert.equal(slugify('/concepts/basic-concepts'), 'concepts-basic-concepts');
  assert.equal(slugify('/concepts/rest/'), 'concepts-rest');
  assert.equal(slugify('  Foo__Bar!! '), 'foo-bar');
  assert.equal(slugify('/'), '');
  assert.equal(slugify(''), '');
  const long = slugify(`/x/${'abcdefghij'.repeat(10)}`);
  assert.ok(long.length <= 64);
  assert.match(long, SLUG_PATTERN);
});

// ---------------------------------------------------------------------------
// 4. createOfficialDocs against the offline fake site
// ---------------------------------------------------------------------------

test('createOfficialDocs builds the catalog in official order', async (t) => {
  const dir = await tempDir(t);
  const { catalog } = await buildFakeCatalog(dir);

  assert.equal(catalog.ok, true);
  assert.equal(catalog.source, 'paimon.apache.org');
  assert.equal(catalog.baseUrl, SITE);
  assert.equal(catalog.version, 'master');
  assert.equal(catalog.stale, false);
  assert.match(catalog.builtAt, /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/);
  assert.ok(Array.isArray(catalog.warnings));

  assert.deepEqual(catalog.versions.map((item) => item.version), ['master', '2.1']);
  assert.equal(catalog.versions[0].url, 'https://paimon.apache.org/docs/master');

  assert.deepEqual(
    catalog.sections.map((section) => [section.key, section.title, section.order, section.count]),
    [
      ['concepts', 'Concepts', 1, 10],
      ['append-table', 'Append Table', 2, 3],
      ['flink', 'Engine Flink', 3, 3],
      ['overview', 'Overview', 4, 2],
    ],
  );

  const concepts = catalog.docs.filter((doc) => doc.section === 'concepts');
  assert.deepEqual(
    concepts.map((doc) => [doc.order, doc.slug]),
    [
      [1, 'concepts'],
      [2, 'concepts-basic-concepts'],
      [3, 'concepts-concurrency-control'],
      [4, 'concepts-catalog'],
      [5, 'concepts-data-types'],
      [6, 'concepts-rest'],
      [7, 'concepts-rest-bear'],
      [8, 'concepts-rest-dlf'],
      [9, 'concepts-rest-tables'],
      [10, 'concepts-rest-semantic-views'],
    ],
    'sidebar order, then unlisted sitemap pages appended',
  );
  const basic = catalog.docs.find((doc) => doc.slug === 'concepts-basic-concepts');
  assert.equal(basic.title, 'Basic Concepts');
  assert.equal(basic.group, 'Core Concepts');
  assert.equal(basic.url, '/docs/master/concepts/basic-concepts');
  assert.equal(catalog.docs.find((doc) => doc.slug === 'concepts-rest').group, 'REST Catalog');
  assert.equal(catalog.docs.find((doc) => doc.slug === 'concepts-rest-bear').group, 'Authentication');
  assert.equal(catalog.docs.find((doc) => doc.slug === 'concepts').group, null);

  const overview = catalog.docs.filter((doc) => doc.section === 'overview');
  assert.deepEqual(overview.map((doc) => doc.slug), ['versions', 'index']);
  assert.equal(overview.find((doc) => doc.slug === 'index').title, 'Apache Paimon');
  assert.equal(overview.find((doc) => doc.slug === 'versions').title, 'Versions');

  assert.ok(catalog.docs.some((doc) => doc.slug === 'flink-procedures-permissions'));
  assert.ok(!catalog.docs.some((doc) => doc.url.endsWith('/search')), 'the site search page is not documentation');

  const slugs = catalog.docs.map((doc) => doc.slug);
  assert.equal(new Set(slugs).size, slugs.length, 'slugs are unique');
  for (const slug of slugs) assert.match(slug, SLUG_PATTERN);
  const sectionKeys = new Set(catalog.sections.map((section) => section.key));
  for (const doc of catalog.docs) assert.ok(sectionKeys.has(doc.section), `unknown section ${doc.section}`);
  for (const doc of catalog.docs) assert.match(doc.url, /^\/docs\/master\//);
});

test('catalog cache is written, reused and refreshed only when stale', async (t) => {
  const dir = await tempDir(t);
  const first = await buildFakeCatalog(dir);
  const cachePath = path.join(dir, 'catalog-master.json');
  const raw = JSON.parse(await readFile(cachePath, 'utf8'));
  assert.equal(typeof raw.builtAt, 'string');
  assert.equal(raw.docs.length, first.catalog.docs.length);
  assert.deepEqual(raw.sections, first.catalog.sections);

  const callsAfterBuild = first.calls.length;
  const secondCall = await first.docs.index();
  assert.equal(secondCall.docs.length, first.catalog.docs.length);
  assert.equal(first.calls.length, callsAfterBuild, 'a second index() makes no requests');

  const offlineCalls = [];
  const reused = createOfficialDocs({
    baseUrl: SITE,
    version: 'master',
    cacheDir: dir,
    ttlMs: 3_600_000,
    docTtlMs: 3_600_000,
    timeoutMs: 5_000,
    logger: {},
    fetchImpl: async (url) => {
      offlineCalls.push(url);
      throw new Error('network disabled');
    },
  });
  const fromDisk = await reused.index();
  assert.equal(fromDisk.docs.length, first.catalog.docs.length);
  assert.equal(offlineCalls.length, 0, 'a fresh catalog cache is used without a request');

  // A failed forced refresh degrades to the cached catalog with `stale: true`.
  const stale = await reused.index({ refresh: true });
  assert.equal(stale.stale, true);
  assert.equal(stale.docs.length, first.catalog.docs.length);
  assert.ok(stale.warnings.some((warning) => warning.includes('could not refresh')));
  assert.ok(offlineCalls.length > 0);
});

test('a cold cache without network rejects with DOCS_OFFLINE', async (t) => {
  const dir = await tempDir(t);
  const docs = createOfficialDocs({
    baseUrl: SITE,
    version: 'master',
    cacheDir: dir,
    ttlMs: 3_600_000,
    docTtlMs: 3_600_000,
    timeoutMs: 5_000,
    logger: {},
    fetchImpl: async () => {
      throw new Error('network disabled');
    },
  });
  await assert.rejects(async () => {
    await docs.index();
  }, (error) => {
    assert.equal(error.code, 'DOCS_OFFLINE');
    assert.match(error.message, /cannot read the Apache Paimon documentation/);
    return true;
  });
});

test('a missing or unwritable cache never crashes the plugin', async (t) => {
  const root = await tempDir(t);
  const blocked = path.join(root, 'blocked');
  await writeFile(blocked, 'not a directory', 'utf8');
  const warnings = [];
  const docs = createOfficialDocs({
    baseUrl: SITE,
    version: 'master',
    cacheDir: blocked,
    ttlMs: 3_600_000,
    docTtlMs: 3_600_000,
    timeoutMs: 5_000,
    logger: { warn: (message) => warnings.push(message) },
    fetchImpl: fakeFetch(),
  });
  const catalog = await docs.index();
  assert.ok(catalog.docs.length > 0);
  assert.ok(warnings.some((warning) => warning.includes('could not write the docs cache')));

  const missing = path.join(root, 'never-created');
  const noCache = createOfficialDocs({
    baseUrl: SITE,
    version: 'master',
    cacheDir: missing,
    ttlMs: 3_600_000,
    docTtlMs: 3_600_000,
    timeoutMs: 5_000,
    logger: {},
    fetchImpl: fakeFetch(),
  });
  assert.ok((await noCache.index()).docs.length > 0);
});

test('read() converts and caches pages, and returns null for unknown slugs', async (t) => {
  const dir = await tempDir(t);
  const { docs, calls } = await buildFakeCatalog(dir);

  const beforeRead = calls.length;
  const document = await docs.read('concepts-basic-concepts');
  assert.ok(document !== null);
  assert.equal(document.slug, 'concepts-basic-concepts');
  assert.equal(document.title, 'Basic Concepts');
  assert.equal(document.section, 'concepts');
  assert.equal(document.group, 'Core Concepts');
  assert.equal(document.url, '/docs/master/concepts/basic-concepts');
  assert.match(document.markdown, /^#{1,6} /m, 'markdown contains a heading');
  assert.match(document.markdown, /Intro text for basics/);
  assert.ok(calls.length > beforeRead, 'the page was fetched');

  const withoutFences = document.markdown
    .replace(/```[\s\S]*?```/g, '')
    .replace(/`[^`\n]*`/g, '');
  assert.doesNotMatch(withoutFences, /<[A-Za-z][^>]*>/, 'no raw HTML outside code');

  const docCachePath = path.join(dir, 'doc-master', 'concepts-basic-concepts.json');
  const cachedRaw = JSON.parse(await readFile(docCachePath, 'utf8'));
  assert.equal(cachedRaw.title, 'Basic Concepts');
  assert.equal(typeof cachedRaw.markdown, 'string');
  assert.equal(typeof cachedRaw.builtAt, 'string');

  const callsAfterRead = calls.length;
  await docs.read('concepts-basic-concepts');
  assert.equal(calls.length, callsAfterRead, 'the in-memory copy is reused');

  const offlineCalls = [];
  const reused = createOfficialDocs({
    baseUrl: SITE,
    version: 'master',
    cacheDir: dir,
    ttlMs: 3_600_000,
    docTtlMs: 3_600_000,
    timeoutMs: 5_000,
    logger: {},
    fetchImpl: async (url) => {
      offlineCalls.push(url);
      throw new Error('network disabled');
    },
  });
  const cachedDocument = await reused.read('concepts-basic-concepts');
  assert.equal(cachedDocument.markdown, document.markdown);
  assert.equal(offlineCalls.length, 0, 'the document cache serves the page');

  assert.equal(await docs.read('no-such-document'), null);
  assert.equal(await docs.read('../../etc/passwd'), null);
});

test('read() serves a stale page cache on transport failure and rejects with DOC_UNAVAILABLE otherwise', async (t) => {
  const dir = await tempDir(t);
  await buildFakeCatalog(dir);

  const pageUrl = `${DOCS_ROOT}concepts/basic-concepts`;
  const failing = () => fakeFetch({ failing: new Set([pageUrl]) });
  const docs = createOfficialDocs({
    baseUrl: SITE,
    version: 'master',
    cacheDir: dir,
    ttlMs: 3_600_000,
    docTtlMs: 3_600_000,
    timeoutMs: 1_000,
    logger: {},
    fetchImpl: failing(),
  });

  await assert.rejects(async () => {
    await docs.read('concepts-basic-concepts');
  }, (error) => {
    assert.equal(error.code, 'DOC_UNAVAILABLE');
    return true;
  });

  // A cached page is served even when it is older than the TTL.
  await mkdir(path.join(dir, 'doc-master'), { recursive: true });
  await writeFile(
    path.join(dir, 'doc-master', 'concepts-basic-concepts.json'),
    JSON.stringify({
      builtAt: '2000-01-01T00:00:00.000Z',
      title: 'Basic Concepts',
      description: '',
      markdown: '## Stale but usable\n',
    }),
    'utf8',
  );
  const stale = await docs.read('concepts-basic-concepts');
  assert.equal(stale.markdown, '## Stale but usable\n');
  assert.equal(stale.title, 'Basic Concepts');
});

// ---------------------------------------------------------------------------
// 5. Live site (network required)
// ---------------------------------------------------------------------------

test('live: crawls paimon.apache.org master and reads one page', async (t) => {
  const dir = await tempDir(t);
  const startedAt = Date.now();
  const docs = createOfficialDocs({
    baseUrl: SITE,
    version: 'master',
    cacheDir: dir,
    ttlMs: 0,
    docTtlMs: 0,
    timeoutMs: 30_000,
    logger: {},
  });
  const catalog = await docs.index();
  const elapsedMs = Date.now() - startedAt;

  assert.ok(catalog.docs.length >= 200, `expected at least 200 documents, got ${catalog.docs.length}`);
  assert.equal(catalog.sections.length, 16, '15 official sections plus the overview fallback');
  assert.equal(catalog.sections.filter((section) => section.key !== 'overview').length, 15);
  assert.deepEqual(
    catalog.sections.slice(0, 7).map((section) => section.title),
    ['Concepts', 'Append Table', 'Primary-Key Table', 'Multimodal Table', 'Engine Flink', 'Engine Spark', 'PyPaimon & AI'],
  );
  assert.equal(catalog.sections[catalog.sections.length - 1].key, 'overview');
  assert.equal(catalog.sections[catalog.sections.length - 1].order, 16);

  const concepts = catalog.docs.filter((doc) => doc.section === 'concepts');
  assert.equal(concepts.length, 25);
  assert.deepEqual(concepts.slice(0, 9).map((doc) => doc.slug), [
    'concepts',
    'concepts-basic-concepts',
    'concepts-concurrency-control',
    'concepts-catalog',
    'concepts-data-types',
    'concepts-views',
    'concepts-functions',
    'concepts-system-tables',
    'concepts-rest',
  ]);
  assert.equal(concepts[1].order, 2);
  assert.equal(concepts[1].group, 'Core Concepts');
  assert.equal(concepts[8].group, 'REST Catalog');
  assert.equal(catalog.docs.find((doc) => doc.slug === 'concepts-rest-bear').group, 'Authentication');
  assert.equal(catalog.docs.find((doc) => doc.slug === 'index').title, 'Apache Paimon');
  assert.equal(catalog.docs.find((doc) => doc.slug === 'versions').title, 'Versions');

  const slugs = catalog.docs.map((doc) => doc.slug);
  assert.equal(new Set(slugs).size, slugs.length, 'slugs are unique');
  for (const slug of slugs) assert.match(slug, SLUG_PATTERN);
  const sectionKeys = new Set(catalog.sections.map((section) => section.key));
  for (const doc of catalog.docs) assert.ok(sectionKeys.has(doc.section), `unknown section ${doc.section}`);

  const document = await docs.read('concepts-basic-concepts');
  assert.ok(document !== null);
  assert.equal(document.title, 'Basic Concepts');
  assert.ok(document.markdown.length > 200);
  assert.match(document.markdown, /^#{1,6} /m, 'markdown contains a heading');
  const withoutFences = document.markdown
    .replace(/```[\s\S]*?```/g, '')
    .replace(/`[^`\n]*`/g, '');
  assert.doesNotMatch(withoutFences, /<[A-Za-z][^>]*>/, 'no raw HTML outside code');

  console.log(
    `live docs: ${catalog.docs.length} documents, ${catalog.sections.length} sections, `
    + `${catalog.versions.length} versions, catalog ${elapsedMs}ms, total ${Date.now() - startedAt}ms`,
  );
});
