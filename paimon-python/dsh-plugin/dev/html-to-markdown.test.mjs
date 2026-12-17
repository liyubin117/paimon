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
 * Tests for `lib/html-to-markdown.js`.
 *
 * The first block runs against three saved live pages (Docusaurus SSR HTML) under
 * `dev/fixtures`; later blocks use small synthetic documents for markup the current live pages
 * do not contain yet (tabs, details, no-language fences, cross-version links, escaping).
 *
 * Run from the bundle root: `node --test dev/html-to-markdown.test.mjs`.
 */

import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { convertDocPage } from '../lib/html-to-markdown.js';

const HERE = dirname(fileURLToPath(import.meta.url));
const FIXTURES = join(HERE, 'fixtures');

/** The saved pages and the canonical (trailing-slash-free) URL each one was read from. */
const PAGES = {
  basic: {
    file: 'basic-concepts.html',
    url: 'https://paimon.apache.org/docs/master/concepts/basic-concepts',
  },
  trino: {
    file: 'trino.html',
    url: 'https://paimon.apache.org/docs/master/ecosystem/trino',
  },
  kafka: {
    file: 'kafka-cdc.html',
    url: 'https://paimon.apache.org/docs/master/cdc-ingestion/kafka-cdc',
  },
};

/** Read one saved fixture. */
function readFixture(file) {
  return readFileSync(join(FIXTURES, file), 'utf8');
}

/** Decode the few entities that appear in Prism code spans. */
function decodeCodeEntities(value) {
  return value
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#x27;/g, "'")
    .replace(/&#39;/g, "'");
}

/** Slugs used by the tests: version-relative path with slashes flattened. */
function slugFor(path) {
  return path.length === 0 ? 'index' : path.replace(/\//g, '-');
}

/** Simulate the catalog resolver: every `/docs/master/<path>` found in the saved pages. */
const CATALOG_PATHS = new Set();
for (const page of Object.values(PAGES)) {
  const html = readFixture(page.file);
  for (const match of html.matchAll(/href="\/docs\/master\/([^"?#]*)/g)) {
    const path = match[1].replace(/\/+$/, '');
    if (path.length === 0) continue;
    if (/\.(?:svg|png|jpe?g|gif|css|js|html?)$/i.test(path)) continue;
    if (path.startsWith('assets/') || path.startsWith('api/')) continue;
    CATALOG_PATHS.add(path);
  }
}
// Relative links only, so they never appear as `/docs/master/...` in the fixtures.
CATALOG_PATHS.add('maintenance/configurations');

/** Resolve only catalog-known same-version pages, like `lib/official.js` does. */
function catalogResolver(absoluteUrl) {
  const match = /^https:\/\/paimon\.apache\.org\/docs\/master\/([^?#]*)$/.exec(absoluteUrl);
  if (match === null) return null;
  const path = match[1].replace(/\/+$/, '');
  if (path.length === 0) return 'index';
  return CATALOG_PATHS.has(path) ? slugFor(path) : null;
}

/** Convert one saved fixture with the catalog resolver. */
function convert(name, options = {}) {
  const page = PAGES[name];
  return convertDocPage(readFixture(page.file), {
    pageUrl: page.url,
    resolveLink: catalogResolver,
    ...options,
  });
}

/** Extract the first Prism code line straight from the fixture HTML (ground truth). */
function firstCodeLine(html) {
  const match = /<div class="token-line"[^>]*>([\s\S]*?)<\/div>/.exec(html);
  assert.ok(match !== null, 'fixture contains a Prism token line');
  return decodeCodeEntities(match[1].replace(/<[^>]*>/g, ''));
}

/**
 * Split markdown into fenced code blocks, asserting the fences are balanced and each block is
 * closed by a fence at least as long as its opener.
 */
function fencedBlocks(markdown) {
  const blocks = [];
  let current = null;
  for (const line of markdown.split('\n')) {
    const fence = /^(`{3,})(.*)$/.exec(line);
    if (fence !== null) {
      if (current === null) {
        current = { marker: fence[1], info: fence[2].trim(), lines: [] };
      } else {
        assert.ok(
          fence[1].length >= current.marker.length,
          `closing fence for ${current.info || 'plain'} block is long enough`,
        );
        blocks.push(current);
        current = null;
      }
      continue;
    }
    if (current !== null) current.lines.push(line);
  }
  assert.equal(current, null, 'code fences are balanced');
  return blocks;
}

/** Markdown with all fenced code removed. */
function outsideFences(markdown) {
  const lines = markdown.split('\n');
  const kept = [];
  let inFence = false;
  for (const line of lines) {
    if (/^`{3,}/.test(line)) {
      inFence = !inFence;
      continue;
    }
    if (!inFence) kept.push(line);
  }
  assert.equal(inFence, false, 'code fences are balanced');
  return kept.join('\n');
}

/** Remove inline code spans so their `<...>` content is not mistaken for markup. */
function stripInlineCode(markdown) {
  return markdown.replace(/(`+)[\s\S]*?\1/g, ' ');
}

/** Assert no raw HTML/JSX or comment survived outside fenced code. */
function assertNoRawHtml(markdown) {
  const prose = stripInlineCode(outsideFences(markdown));
  const tag = /(?<!\\)<\/?[A-Za-z][^>]*>/.exec(prose);
  assert.equal(tag, null, `raw HTML tag survived: ${tag === null ? '' : tag[0]}`);
  const comment = /(?<!\\)<!--/.exec(prose);
  assert.equal(comment, null, 'HTML comment survived');
}

/** Assert the output obeys the block layout contract. */
function assertLayout(markdown) {
  assert.ok(markdown.length === 0 || markdown.endsWith('\n'), 'ends with one newline');
  assert.ok(!markdown.endsWith('\n\n'), 'exactly one trailing newline');
  assert.doesNotMatch(markdown, /\n\n\n/, 'no triple blank lines');
  for (const line of markdown.split('\n')) {
    assert.equal(line.trimEnd(), line, 'no trailing whitespace');
  }
  fencedBlocks(markdown);
  assertNoRawHtml(markdown);
}

/* -------------------------------------------------------------------------- *
 * Saved live pages
 * -------------------------------------------------------------------------- */

test('extracts the article title and drops documentation chrome', () => {
  assert.equal(convert('basic').title, 'Basic Concepts');
  assert.equal(convert('trino').title, 'Trino');
  assert.equal(convert('kafka').title, 'Kafka CDC');

  for (const name of ['basic', 'trino', 'kafka']) {
    const result = convert(name);
    const markdown = result.markdown;
    assert.equal(typeof result.description, 'string');
    // The live pages declare the first content line as the description; for these docs it is
    // the `<!--` license comment, which must never reach the reader.
    assert.doesNotMatch(result.description, /<!--|<[A-Za-z/]/, `${name} description is clean`);
    for (const chrome of [
      'theme-doc-toc',
      'theme-doc-footer',
      'theme-doc-breadcrumbs',
      'hash-link',
      'Edit this page',
      '<nav',
      '<footer',
      'tocCollapsible',
    ]) {
      assert.ok(!markdown.includes(chrome), `${name}: ${chrome} dropped`);
    }
    assert.ok(markdown.length > 1000, `${name}: article body converted`);
    assertLayout(markdown);
  }
});

test('falls back to the document title and extracts a real description', () => {
  const html = `<html><head><title>Catalog | Apache Paimon</title>
<meta name="description" content="Catalogs organize databases &amp; tables."></head>
<body><article><div class="theme-doc-markdown markdown"><p>Body</p></div></article></body></html>`;

  const result = convertDocPage(html, {});
  assert.equal(result.title, 'Catalog');
  assert.equal(result.description, 'Catalogs organize databases & tables.');
  assert.equal(result.markdown, 'Body\n');

  // An article h1 wins over the <title>, and is not repeated as a heading in the body.
  const withHeading = html.replace('<p>Body</p>', '<h1>Catalog Reference</h1><p>Body</p>');
  const headed = convertDocPage(withHeading, {});
  assert.equal(headed.title, 'Catalog Reference');
  assert.equal(headed.markdown, 'Body\n');

  // The live-site quirk: a comment fragment as the description is cleaned away.
  const commented = html.replace(
    'content="Catalogs organize databases &amp; tables."',
    'content="&lt;!--"',
  );
  assert.equal(convertDocPage(commented, {}).description, '');
});

test('basic-concepts: headings, tables, lists and image captions', () => {
  const { markdown } = convert('basic');

  assert.match(markdown, /^## Table Types$/m);
  assert.match(markdown, /^## Catalog and Schema$/m);
  assert.match(markdown, /^## File Layouts$/m);
  assert.match(markdown, /^### Read a Snapshot$/m);
  assert.match(markdown, /^## Partition$/m);

  // GFM tables keep their header and every data row.
  assert.ok(markdown.includes('| Table type or storage mode | Logical behavior | Typical use |'));
  assert.ok(markdown.includes('| Snapshot | Change | Live data files | Batch query result for key `42` |'));
  assert.ok(markdown.includes('| [Append table](doc:append-table) |'));

  // Lists: unordered and ordered markers.
  assert.match(markdown, /^- \*\*Fixed buckets\*\* distribute records/m);
  assert.match(markdown, /^1\. Select a snapshot, usually the latest one/m);
  assert.match(markdown, /^4\. Read the selected data files/m);

  // The SVG diagram becomes an image caption, never a data: URL or an <img> tag.
  assert.match(markdown, /\*\[image: A snapshot references its schema[^\]]*\]\*/);
  assert.ok(!markdown.includes('data:image'));
  assert.ok(!markdown.includes('<img'));

  // Internal links become doc: links and keep their fragment.
  assert.ok(markdown.includes('[batch row-level operations](doc:append-table#row-level-operations)'));
  assert.ok(markdown.includes('[File Layout and Reads](doc:multimodal-table-data-evolution-file-layout)'));
});

test('trino: code fences with language, admonition, table and external links', () => {
  const html = readFixture(PAGES.trino.file);
  const { markdown } = convert('trino');
  const blocks = fencedBlocks(markdown);

  assert.ok(blocks.length >= 10, 'all code blocks converted');
  const fenceLines = markdown.split('\n').filter((line) => /^`{3,}/.test(line)).length;
  assert.equal(fenceLines % 2, 0, 'fenced block count is even');
  assert.equal(blocks[0].info, 'bash');
  assert.equal(blocks[0].lines[0], firstCodeLine(html));

  const sql = blocks.filter((block) => block.info === 'sql');
  assert.ok(sql.length > 0, 'SQL blocks keep their language');
  assert.equal(sql[0].lines[0], 'CREATE SCHEMA paimon.test_db;');
  assert.ok(markdown.includes('```sql\nCREATE SCHEMA paimon.test_db;\n```'));
  assert.ok(!markdown.includes('```python'));

  // Language-less fenced text and properties blocks survive as fenced code.
  assert.ok(blocks.some((block) => block.info === 'text'));
  assert.ok(blocks.some((block) => block.info === 'properties'));

  // The warning admonition is a blockquote whose title is its bold first line.
  assert.match(markdown, /^> \*\*Numeric tag names\*\*$/m);
  assert.match(markdown, /^> A numeric tag name takes precedence/m);
  assert.ok(!markdown.includes('theme-admonition'));
  assert.ok(!markdown.includes('admonitionHeading'));

  assert.ok(markdown.includes('| Paimon type | Trino type |'));
  assert.ok(markdown.includes('| `TIMESTAMP WITH LOCAL TIME ZONE` | `TIMESTAMP WITH TIME ZONE` |'));

  // External links stay absolute; known pages become doc: links with their fragment.
  assert.ok(markdown.includes('[Apache Paimon Trino](https://github.com/apache/paimon-trino)'));
  assert.ok(markdown.includes('[download page](doc:project-download#engine-jars)'));

  // No copy-button or code-block title text leaked in.
  assert.ok(!markdown.includes('Copy'));
  assertLayout(markdown);
});

test('kafka-cdc: big tables flatten to one line per row, code and lists convert', () => {
  const html = readFixture(PAGES.kafka.file);
  const { markdown } = convert('kafka');

  const configHeader = '| Configuration | Description |';
  assert.ok(markdown.includes(configHeader), 'configuration table header');
  assert.ok(markdown.includes('| --warehouse | The path to Paimon warehouse. |'));
  assert.ok(markdown.includes('| Option | Default | Description |'));
  assert.ok(markdown.includes('| `schema.registry.url` | None |'));

  // The long option list inside one cell is flattened with the cell on one line.
  const mappingRow = markdown
    .split('\n')
    .find((line) => line.startsWith('| --type_mapping |'));
  assert.ok(mappingRow !== undefined, '--type_mapping row present');
  assert.ok(mappingRow.includes('tinyint1-not-bool'));
  assert.ok(mappingRow.includes('to-string'));
  assert.ok(mappingRow.endsWith(' |'));

  // h5 elements inside cells are text, not headings.
  assert.doesNotMatch(markdown, /^#{2,6} --warehouse/m);

  // Table rows are single lines; no cell was split across lines.
  for (const line of markdown.split('\n')) {
    if (line.startsWith('|')) assert.ok(line.endsWith(' |'), `table row closed: ${line.slice(0, 40)}`);
  }

  const blocks = fencedBlocks(markdown);
  assert.equal(blocks[0].info, 'text');
  assert.equal(blocks[0].lines[0], firstCodeLine(html));
  assert.ok(blocks.some((block) => block.info === 'bash'));
  const bash = blocks.find((block) => block.info === 'bash');
  assert.ok(bash.lines[0].startsWith('<FLINK_HOME>/bin/flink run'));
  assert.ok(markdown.includes('```bash\n<FLINK_HOME>/bin/flink run \\\n'));

  // Relative documentation links are resolved against the page URL, then mapped to doc:.
  assert.ok(markdown.includes('[here](doc:cdc-ingestion-action-configuration#computed-functions)'));
  assert.ok(markdown.includes('[Starting with an Empty Topic](doc:cdc-ingestion-action-configuration#starting-with-an-empty-topic)'));
  assert.ok(!markdown.includes('](./'));
  assert.ok(!markdown.includes('](../'));
  assert.ok(!markdown.includes('(../maintenance'));

  // Unordered list under "Supported Formats" stays a list.
  assert.match(markdown, /^- Missing field types are mapped to `STRING`\./m);
  assertLayout(markdown);
});

/* -------------------------------------------------------------------------- *
 * Synthetic documents: link resolution
 * -------------------------------------------------------------------------- */

test('links: doc slugs, fragments, anchors, cross-version and unknown targets', () => {
  const html = `<html><body><article><div class="theme-doc-markdown markdown">
<h1>Links</h1>
<p><a href="/docs/master/concepts/catalog">catalog</a>
<a href="/docs/master/append-table/#row-level-operations">ops</a>
<a href="#table-types">anchor</a>
<a href="/docs/2.1/concepts/basic-concepts">older</a>
<a href="https://github.com/apache/paimon">github</a>
<a href="/docs/master/unknown-page">unknown</a>
<a href="javascript:void(0)">js only</a>
<a href="../maintenance/configurations#catalogoptions">relative</a></p>
</div></article></body></html>`;

  const result = convertDocPage(html, {
    pageUrl: 'https://paimon.apache.org/docs/master/concepts/basic-concepts',
    resolveLink: catalogResolver,
  });
  const { markdown } = result;

  assert.ok(markdown.includes('[catalog](doc:concepts-catalog)'));
  assert.ok(markdown.includes('[ops](doc:append-table#row-level-operations)'));
  assert.ok(markdown.includes('[anchor](#table-types)'));
  assert.ok(markdown.includes('[older](https://paimon.apache.org/docs/2.1/concepts/basic-concepts)'));
  assert.ok(markdown.includes('[github](https://github.com/apache/paimon)'));
  // Catalog-unknown URLs stay absolute so the browser can open them.
  assert.ok(markdown.includes('[unknown](https://paimon.apache.org/docs/master/unknown-page)'));
  // javascript: targets are reduced to their label.
  assert.ok(markdown.includes('js only'));
  assert.ok(!markdown.includes('javascript:'));
  assert.ok(markdown.includes('[relative](doc:maintenance-configurations#catalogoptions)'));
  assert.ok(!markdown.includes('](../'));

  // A trailing-slash page URL (the site's delivered form) resolves relative links the same way.
  const withSlash = convertDocPage(html, {
    pageUrl: 'https://paimon.apache.org/docs/master/concepts/basic-concepts/',
    resolveLink: catalogResolver,
  });
  assert.ok(withSlash.markdown.includes('[relative](doc:maintenance-configurations#catalogoptions)'));

  // No resolver: known internal links stay absolute rather than becoming relative.
  const noResolver = convertDocPage(html, { pageUrl: PAGES.basic.url });
  assert.ok(noResolver.markdown.includes('[catalog](https://paimon.apache.org/docs/master/concepts/catalog)'));
});

/* -------------------------------------------------------------------------- *
 * Synthetic documents: inline and block markup
 * -------------------------------------------------------------------------- */

test('markup: details, kbd, tabs, code titles, images and tables', () => {
  const html = `<html><body><article><div class="theme-doc-markdown markdown">
<h1>Markup</h1>
<p>Press <kbd>Ctrl</kbd>+<kbd>C</kbd> to stop.</p>
<details><summary>More information</summary><p>Inside details.</p></details>
<div class="theme-tabs-container tabs-container tabList__CuJ">
  <ul role="tablist" class="tabs">
    <li role="tab" class="tabs__item tabItem_LNqP">One</li>
    <li role="tab" class="tabs__item tabItem_LNqP">Two</li>
  </ul>
  <div class="margin-top--md">
    <div role="tabpanel" class="tabItem_Ymn6"><p>Panel one <code>a</code></p></div>
    <div role="tabpanel" class="tabItem_Ymn6"><p>Panel two</p></div>
  </div>
</div>
<div class="language-python codeBlockContainer_X theme-code-block">
  <div class="codeBlockTitle_X">example.py</div>
  <div class="codeBlockContent_X">
    <pre class="prism-code language-python"><code>
      <div class="token-line"><span class="token plain">print(1)</span><br></div>
    </code></pre>
    <div class="buttonGroup_X"><button class="copyButton_X">Copy</button></div>
  </div>
</div>
<div class="codeBlockContainer_X theme-code-block"><div class="codeBlockContent_X"><pre class="prism-code"><code>
  <div class="token-line"><span class="token plain">plain text</span><br></div>
</code></pre></div></div>
<p><img src="data:image/svg+xml;base64,AAAA" alt="   "></p>
<table>
  <thead><tr><th align="left">Kind</th><th>Value</th></tr></thead>
  <tbody><tr><td><code>a|b</code></td><td><a href="/docs/master/concepts/catalog">catalog</a></td></tr></tbody>
</table>
</div></article></body></html>`;

  const { markdown } = convertDocPage(html, {
    pageUrl: PAGES.basic.url,
    resolveLink: catalogResolver,
  });

  assert.ok(markdown.includes('Press `Ctrl`+`C` to stop.'));
  assert.ok(markdown.includes('**More information**'));
  assert.ok(markdown.includes('Inside details.'));
  assert.ok(markdown.includes('**One**'));
  assert.ok(markdown.includes('Panel one `a`'));
  assert.ok(markdown.includes('**Two**'));
  assert.ok(markdown.includes('Panel two'));
  // Code block title and copy button are chrome, not content.
  assert.ok(!markdown.includes('example.py'));
  assert.ok(!markdown.includes('Copy'));
  assert.ok(markdown.includes('```python\nprint(1)\n```'));
  // A block without a language still becomes a fenced block.
  assert.ok(markdown.includes('```\nplain text\n```'));
  assert.ok(markdown.includes('*[image]*'));
  assert.ok(!markdown.includes('data:image'));
  assert.ok(markdown.includes('| :--- | --- |'));
  assert.ok(markdown.includes('| `a|b` | [catalog](doc:concepts-catalog) |'));
  assertLayout(markdown);
});

test('markup: nested lists, ordered start, blockquote, hr and unknown elements', () => {
  const html = `<html><body><article><div class="theme-doc-markdown markdown">
<h1>Blocks</h1>
<ul><li><p>outer</p><ul><li>inner</li><li><p>inner two</p></li></ul></li><li>second</li></ul>
<ol start="3"><li>three</li><li>four</li></ol>
<blockquote><p>quoted text</p></blockquote>
<hr>
<MyWidget data-x="1">custom widget text</MyWidget>
</div></article></body></html>`;

  const { markdown } = convertDocPage(html, { pageUrl: PAGES.basic.url });

  assert.ok(markdown.includes('- outer\n  - inner'));
  assert.ok(markdown.includes('- second'));
  assert.ok(markdown.includes('3. three\n4. four'));
  assert.ok(markdown.includes('> quoted text'));
  assert.ok(markdown.includes('\n---\n'));
  assert.ok(markdown.includes('custom widget text'));
  assert.ok(!markdown.includes('MyWidget'));
  assertLayout(markdown);
});

test('prose: markdown-significant characters are escaped, not rendered as markup', () => {
  const html = `<html><body><article><div class="theme-doc-markdown markdown">
<h1>Escaping</h1>
<p>5 * 3 = 15 and a backtick \` and a star \\* stay literal.</p>
<p># not a heading</p>
<p>- not a list item</p>
<p>1. not an ordered item</p>
<p>An ampersand &amp; a less-than &lt;Tabs&gt; tag.</p>
<table><thead><tr><th>A</th><th>B</th></tr></thead>
<tbody><tr><td>a | b</td><td><code>x|y</code></td></tr></tbody></table>
</div></article></body></html>`;

  const { markdown } = convertDocPage(html, { pageUrl: PAGES.basic.url });

  assert.match(markdown, /5 \\\* 3 = 15/);
  assert.match(markdown, /a backtick \\`/);
  assert.match(markdown, /\\\* stay literal/);
  assert.doesNotMatch(markdown, /^# not a heading/m);
  assert.match(markdown, /\\# not a heading/);
  assert.match(markdown, /\\- not a list item/);
  assert.match(markdown, /1\\\. not an ordered item/);
  assert.ok(markdown.includes('& a less-than'));
  // The literal angle brackets are escaped, so no raw tag reaches the renderer.
  assert.ok(markdown.includes('\\<Tabs\\>'));
  assert.ok(markdown.includes('| a \\| b | `x|y` |'));
  assertLayout(markdown);
});

/* -------------------------------------------------------------------------- *
 * Stability and robustness
 * -------------------------------------------------------------------------- */

test('conversion is deterministic', () => {
  const first = convert('basic');
  const second = convert('basic');
  assert.deepEqual(first, second);
  assert.equal(first.markdown, second.markdown);

  const trinoFirst = convert('kafka');
  const trinoSecond = convert('kafka');
  assert.equal(trinoFirst.markdown, trinoSecond.markdown);
});

test('empty and malformed documents never throw', () => {
  assert.deepEqual(convertDocPage(''), { title: '', description: '', markdown: '' });
  assert.deepEqual(convertDocPage('<html></html>'), { title: '', description: '', markdown: '' });
  const malformed = '<div class="theme-doc-markdown markdown"><p>unclosed <b>bold <div>next';
  const result = convertDocPage(malformed, {});
  assert.match(result.markdown, /^unclosed \*\*bold next\*\*\n$/);
  assert.equal(result.title, '');
  assertNoRawHtml(result.markdown);
});

/* -------------------------------------------------------------------------- *
 * Live network check (the plugin reads the docs live, so this must work)
 * -------------------------------------------------------------------------- */

test('live paimon page converts to reader-safe markdown', { timeout: 40000 }, async () => {
  const url = 'https://paimon.apache.org/docs/master/concepts/basic-concepts/';
  const response = await fetch(url, {
    headers: { 'user-agent': 'dsh-paimon-test' },
    signal: AbortSignal.timeout(30000),
  });
  assert.equal(response.ok, true, `live fetch ${response.status}`);
  const html = await response.text();

  const pageUrl = 'https://paimon.apache.org/docs/master/concepts/basic-concepts';
  const result = convertDocPage(html, { pageUrl, resolveLink: catalogResolver });

  assert.equal(result.title, 'Basic Concepts');
  assert.ok(result.markdown.length > 1000, 'live article body converted');
  assert.ok(/\(doc:[a-z0-9-]+/.test(result.markdown), 'live internal links resolve to doc: slugs');
  assert.match(result.markdown, /^## Table Types$/m);
  assertLayout(result.markdown);
});
