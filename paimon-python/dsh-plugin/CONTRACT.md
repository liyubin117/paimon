# CONTRACT — @apache/dsh-paimon bundle

Single source of truth for the bundle workstreams. Do not change this file; if a change is
required, message the Lead. Every module must keep the interfaces below exactly.

Bundle root (package directory): `paimon-python/dsh-plugin/` in the Apache Paimon checkout.

```
package.json            Lead        manifest, exports, files, dsh.bundle + dsh.client
cordis.patch.yml        Lead        bundle layer: inserts row id `paimon`
locale/en.json,zh.json  Teammate C  bundle meta title/description
icon.svg                Lead        bundle artwork
CONTRACT.md             Lead        this file
index.js                Lead        Host half: Config, tools, webServer routes
lib/routes.js           Lead        bounded HTTP helpers + route handlers
lib/html.js             Lead        shared tolerant HTML parser + tree helpers (no DOM)
lib/sidebar.js          Teammate A  docs sidebar nav parser, version list, sitemap parser
lib/official.js         Teammate A  official-site catalog crawler, cache, page reader
lib/html-to-markdown.js Teammate B  one docs page HTML -> reader-safe markdown
lib/runtime.js          Lead        pypaimon environment owner (python, venv, install, run)
lib/python.js           Lead        python discovery + subprocess invocation primitives
runner/paimon_runner.py Lead        Python side: catalog + CRUD over pypaimon, JSON in/out
client.js               Teammate C  sidebar docs panel + settings section (environment + warehouse UI)
dev/*.test.mjs          A/B/Lead    node:test harnesses (not listed in package.json `files`)
README.md               Lead        delivery notes
```

**v2 docs source:** the documentation is no longer generated at build time. `lib/docs.js`,
`scripts/gen_docs.py` and the generated `docs/` tree are removed; the Host reads
`https://paimon.apache.org` live (sidebar structure and page bodies) and caches the result
under `<dataDir>/docs-cache`. Nothing about the documentation is produced by a build step.

Everything except `node:` builtins must be relative imports. The bundle is installed as a
link into the profile; `@deepseek-ai/*` packages do NOT resolve from it. Never import them.

---

## 1. Python runner protocol (A produces, B invokes)

Command: `<venvPython> -u <pluginDir>/runner/paimon_runner.py`
`pluginDir` is the absolute path of the bundle root at runtime.

- stdin: exactly one UTF-8 JSON object; the process reads until EOF.
- stdout: exactly one UTF-8 JSON object (one line, trailing newline) and nothing else.
  Diagnostics/logs go to stderr only.
- exit code: 0 whenever the JSON envelope was written, including `ok:false`.
  Nonzero only when no envelope could be produced.
- The runner never prompts and never reads argv.

Envelope:

```json
{"ok": true, "result": {}, "env": {"python": "3.9.6", "pypaimon": "2.1.0"}}
{"ok": false, "error": {"type": "ValidationError|UnsupportedError|PaimonError|RuntimeError",
                        "message": "human readable, no traceback text",
                        "traceback": "full traceback or empty string"},
 "env": {"python": "3.9.6", "pypaimon": "2.1.0"}}
```

`error.type` drives how the host renders the failure: `ValidationError` and
`UnsupportedError` mean the caller should change arguments or table options; `PaimonError`
means the storage/lake operation failed.

### Request ops

Common fields: `warehouse` (string, required for every op except `env`), `catalogOptions`
(object, optional; filesystem catalog by default), `identifier` (`"db.table"`), `database`.

| op | request | result |
| --- | --- | --- |
| `env` | `{}` | `{"python","pypaimon","pyarrow","pandas","platform"}` |
| `list_databases` | — | `{"databases":["default"]}` |
| `list_tables` | `database` | `{"tables":[{"name":"t","identifier":"db.t"}]}` |
| `create_database` | `database`, `ignoreIfExists?` | `{"database","created":true}` |
| `drop_database` | `database`, `ignoreIfNotExists?`, `cascade?` | `{"database","dropped":true}` |
| `get_table` | `identifier` | see TableInfo |
| `create_table` | `identifier`, `columns`, `partitionKeys?`, `primaryKeys?`, `options?`, `ignoreIfExists?` | `{"identifier","created":true}` |
| `alter_table` | `identifier`, `changes` (non-empty array) | TableInfo + `{"schemaId","appliedChanges","changeActions"}` |
| `drop_table` | `identifier`, `ignoreIfNotExists?` | `{"identifier","dropped":true}` |
| `read` | `identifier`, `projection?`, `filter?`, `limit?`, `snapshot?` | see ReadResult |
| `aggregate` | `identifier`, `aggregations`, `groupBy?`, `filter?`, `orderBy?`, `limit?`, `snapshot?` | see AggregateResult |
| `write` | `identifier`, `rows`, `mode` (`append`\|`overwrite`), `overwritePartition?`, `createIfMissing?`, `createOptions?` | `{"identifier","snapshotId","rowCount","mode"}` |
| `delete` | `identifier`, `keys?`, `filter?`, `limit?` | `{"identifier","snapshotId","rowCount"}` |
| `truncate` | `identifier` | `{"identifier","snapshotId"}` |
| `list_snapshots` | `identifier`, `limit?` | `{"snapshots":[{"id","timeMillis","commitKind","commitUser"}]}` |

`columns` entries: `{"name": "id", "type": "BIGINT", "nullable": false, "comment": ""}`.
`type` is a Paimon SQL type string: `BOOLEAN, TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE,
DECIMAL(p,s), STRING, VARCHAR(n), CHAR(n), BYTES, BINARY(n), VARBINARY(n), DATE,
TIMESTAMP(n), TIMESTAMP_LTZ(n), ARRAY<...>, MAP<...>, ROW<...>`. Scalar types are required
for `create_table` type parsing; pass composite types through only when pypaimon accepts
them, and return `UnsupportedError` otherwise.

TableInfo:

```json
{"identifier":"db.t","mode":"primary-key|append|data-evolution",
 "columns":[{"name":"id","type":"BIGINT","nullable":false,"comment":""}],
 "partitionKeys":[],"primaryKeys":["id"],"bucket":1,"options":{"bucket":"1"},
 "snapshotCount":3,"latestSnapshotId":2}
```

ReadResult: rows are objects keyed by column name, JSON-safe values.
`{"columns":[{"name","type"}],"rows":[{"id":1}],"rowCount":2,"truncated":false,"snapshotId":2}`

AggregateResult: one row per group, plus the aggregate aliases, so the shape stays the same
as a read:

```json
{"groupBy":["dt"],
 "aggregations":[{"op":"count","field":null,"as":"count"},
                 {"op":"sum","field":"amount","as":"total"}],
 "columns":[{"name":"dt","type":"STRING"},{"name":"count","type":"BIGINT"},{"name":"total","type":"DOUBLE"}],
 "rows":[{"dt":"2026-10-01","count":100,"total":85106.01}],
 "rowCount":1,"totalGroups":6,"truncated":false,"scannedRows":600,"snapshotId":2}
```

`aggregations` is a non-empty array (max 40) of `{op, field?, as?}`. `op` is `count`
(row count when `field` is omitted, non-null count when given), `countDistinct`, `sum`,
`avg`, `min`, `max`; `sum`/`avg` require a numeric column (`ValidationError` otherwise);
`as` defaults to `count` or `<op>_<field>`. `groupBy` lists table columns; omit it for one
overall row. `orderBy` is `{field, direction}` where `field` is a grouped column or an
aggregate alias (`direction` defaults to `desc`); without it groups are sorted by their
keys. `limit` caps the returned groups (default 1000, max 10000) and sets `truncated`.
`filter` uses the same grammar as `read` and is pushed down when possible, otherwise applied
with pyarrow and reported as `postFiltered: true`. DOUBLE sums/averages are rounded to six
decimals; DECIMAL aggregates are exact decimal strings. A call that would scan more than
5,000,000 rows raises `UnsupportedError` asking for a narrower `filter`.

Row value encoding (both directions):
- integer families → JSON number (BIGINT beyond 2^53 also as JSON number; document the loss);
- FLOAT/DOUBLE → JSON number (NaN/Infinity → null);
- DECIMAL → JSON string exactly as pypaimon renders it;
- DATE → `"YYYY-MM-DD"`;
- TIMESTAMP/TIMESTAMP_LTZ → `"YYYY-MM-DD HH:MM:SS.ffffff"`;
- BYTES/BINARY → base64 string;
- ARRAY → JSON array; MAP → object with string keys; ROW → object;
- null → null.
Writes accept the same encoding and convert back. Missing keys in a row write as null.

`filter` grammar (structured, JSON):

```json
{"op":"and|or|not|eq|ne|lt|lte|gt|gte|isNull|isNotNull|in|startsWith",
 "field":"age","value":30,"values":[1,2],"children":[ ... ]}
```

Push down through `ReadBuilder.new_predicate_builder()` when the op is supported; otherwise
apply with pyarrow after the scan and report `"postFiltered": true` in the result. Unknown
`op` is a `ValidationError`.

`delete` semantics: supported on primary-key tables only. Implement it by writing a batch
that carries the delete row kind (`_VALUE_KIND` = 3 / `"-D"`) for the given key columns;
`rows` may contain only the key columns. `filter`/`limit` are optional conveniences: the
runner reads matching rows, then derives their keys, and deletes them (bounded by `limit`,
default 1000). Append-only and data-evolution tables answer `UnsupportedError` with the
message: "delete requires a primary-key table; use overwrite for append tables".

`write` `mode:"overwrite"` with `overwritePartition` replaces that partition; without it the
whole table is overwritten. `createIfMissing` creates the table from `rows` when the
identifier does not exist (types inferred from the first row, `createOptions` merged in).

### `alter_table` changes

`changes` is a non-empty array; each entry is one schema change:

| entry | fields |
| --- | --- |
| `add_column` | `name`, `type`, optional `comment`, `nullable`, `first`, `after` |
| `drop_column` | `name` |
| `rename_column` | `name`, `newName` |
| `update_column_type` | `name`, `type`, optional `keepNullability` |
| `update_column_comment` | `name`, `comment` |
| `update_column_nullability` | `name`, `nullable` |
| `update_table_comment` | `comment` (`""` clears it) |
| `set_option` | `key`, `value` |
| `remove_option` | `key` |

The vocabulary is snake_case; the pypaimon camelCase spellings (`addColumn`) are accepted too.
Result = the post-change TableInfo plus `schemaId`, `appliedChanges` and `changeActions`.
Existing data files are not rewritten: rows written before a column existed read back as
null for it. Paimon's own schema rules still apply (no dropping/renaming/retyping a partition
column, no dropping a primary-key column, no NOT NULL column on a table that already holds
rows, immutable options after the first snapshot); pypaimon's catalog wraps those failures in
`RuntimeError("Failed to alter table ...")`, so the runner classifies by walking the cause
chain — `ValueError`/`NotImplementedError`/`*NotExistException` become
`ValidationError`/`UnsupportedError`, everything else stays `PaimonError`.

### Version compatibility

Target pypaimon `2.1.0`. Use feature detection (`hasattr`) for anything not present in
`1.3.0+`, and answer `UnsupportedError` with the installed version in the message instead
of raising an opaque AttributeError. Never import optional extras (`datafusion`, `ray`,
`polars`) at module import time.

---

## 2. `lib/runtime.js` (B produces, Lead calls)

```js
export function createRuntime(options)
// options: { config, pluginDir, logger: { info(msg), warn(msg), error(msg) } }
```

`config` is the already-validated Config object from `index.js`:
`{ pythonPath, dataDir, defaultWarehouse, defaultDatabase, maxRows, requestTimeoutMs,
   installTimeoutMs }` — `pythonPath`/`dataDir`/`defaultWarehouse` may be `null`.

Returned object (all methods may be called concurrently unless stated):

| method | contract |
| --- | --- |
| `status()` | `Promise<Status>` |
| `listVersions({ refresh }: { refresh?: boolean })` | `Promise<Versions>`, cached 5 min unless refresh |
| `install(version)` | `Promise<InstallJob>`; starts a background install (does not await it) and rejects with `Error("install in progress")` when one is running |
| `installStatus()` | `InstallJob` (synchronous snapshot, includes the live log) |
| `uninstall()` | `Promise<Status>` |
| `run(request, { timeoutMs, signal }?)` | `Promise<RunResult>` |
| `settings()` | `WarehouseSettings` (synchronous snapshot) |
| `updateSettings({ defaultWarehouse })` | `Promise<WarehouseSettings & {created?: boolean}>`; rejects `Error` with `code = "INVALID_WAREHOUSE"` |
| `effectiveWarehouse()` | `string | null` (synchronous; user setting over the bundle Config) |
| `dispose()` | `void`; terminates a running install subprocess and clears caches |

Status:

```json
{"ready":true,
 "python":{"base":"/usr/bin/python3","version":"3.9.6","source":"config|path|fallback"},
 "venv":{"path":"~/.dsh/paimon/venv","exists":true},
 "pypaimon":{"installed":true,"version":"2.1.0"},
 "install":{"state":"idle","version":null,"startedAt":null,"endedAt":null,"log":""},
 "config":{"dataDir":"...","defaultWarehouse":null,"defaultWarehouseSource":null,
           "defaultDatabase":"default","maxRows":200},
 "error":null}
```

`ready` is true only when the venv exists and `pypaimon.version` is non-null. `python.source`
is `"config"` when `config.pythonPath` supplied it, `"path"` when a PATH lookup found it,
`"fallback"` when a hard-coded candidate was used.

InstallJob: `{"state":"idle|running|succeeded|failed","version":"2.1.0",
"startedAt":1699999999999,"endedAt":null,"log":"...","error":null}`.
`log` holds the tail (max 32 KiB) of the pip output, UTF-8, lines joined with `\n`.

Versions: `{"ok":true,"versions":[{"version":"2.1.0","uploadedAt":"...","requiresPython":">=3.6"}],
"installed":"2.1.0","latest":"2.1.0","stale":false,"message":null}`.
`stale` is true when the answer came from the cache because PyPI was unreachable; `message`
carries the failure text then.

RunResult: `{"ok":true,"result":<runner result>,"durationMs":812,"stderr":""}` or
`{"ok":false,"error":{"type":"...","message":"...","traceback":"..."},"durationMs":812,
"stderr":"..."}`. Transport failures (runner crashed, timeout, no envelope) use
`error.type = "RuntimeError"` and a message that names the cause; the raw stderr tail is in
`stderr` (max 8 KiB).

WarehouseSettings:
```json
{"defaultWarehouse":"/data/warehouse","source":"settings","configDefaultWarehouse":null,
 "saved":true,"settingsPath":"~/.dsh/paimon/settings.json","created":false}
```
`defaultWarehouse` is the **effective** value; `source` says where it came from (`settings` =
`<dataDir>/settings.json`, `config` = the bundle row's `config.defaultWarehouse`, `null` = unset).
Saving validates a local path (expand `~`, resolve, create it with `mkdir -p` when missing, refuse
an existing non-directory) or accepts a storage URI (`scheme://…`) verbatim; `null` clears the
saved value so the Config fallback applies again. `config.defaultWarehouse` in Status is the
effective value and `config.defaultWarehouseSource` repeats the source.

Runtime layout: `dataDir` (default `$DSH_HOME/paimon` or `~/.dsh/paimon`)
holds `venv/`, `state.json` (`{"pypaimonVersion": "2.1.0"}`) and `settings.json`
(`{"defaultWarehouse": "/data/warehouse"}`). Python discovery order:
`config.pythonPath`, then `ctx.subprocess`-free local resolution (`process.env.PATH` scan for
`python3` then `python`), then `/opt/homebrew/bin/python3.11`, `/usr/local/bin/python3`,
`/usr/bin/python3`. Verify a candidate with `<py> -c "import sys; print(sys.version)"`.
Create the venv with `<py> -m venv <dataDir>/venv`, then
`<venv>/bin/pip install --disable-pip-version-check --no-input "pypaimon==<version>"`.
On Windows use `<venv>/Scripts/python.exe`; POSIX is the priority.

The runtime must never throw from `status()`; collect failures into `error` instead.

---

## 3. Documentation source (A and B produce, Lead and C consume)

The documentation is read from the **live official site** — `https://paimon.apache.org/docs/<version>/`.
No markdown is generated at build time and no page copy is bundled.

### 3.1 `lib/sidebar.js` (A)

```js
export function parseSidebar(html) -> SidebarItem[]
// SidebarItem: { label: string, href: string|null, kind: 'category'|'doc', children: SidebarItem[] }
// Read the <nav aria-label="Docs sidebar"> menu, following <li> structure (Docusaurus renders a
// category's children in a sibling <ul>, never inside the <a>). `href` stays site-absolute
// ("/docs/master/concepts/"), `kind` is "category" for links with the `menu__link--sublist`
// class and "doc" for leaf links.

export function parseVersions(html) -> { version: string, label: string, url: string }[]
// Read the docs-version dropdown in the navbar (`a.dropdown__link` hrefs "/docs/<version>").

export function parseSitemap(xml) -> string[]
// Read every <loc> from a Docusaurus sitemap.xml.

export function slugify(value) -> string
// Non-empty lowercase [a-z0-9-] slug, <= 64 chars (same contract as the old generator).
```

### 3.2 `lib/html-to-markdown.js` (B)

```js
export function convertDocPage(html, options) -> { title, description, markdown }
// options: {
//   pageUrl?: string,                       // absolute URL, used as link/image base
//   resolveLink?: (absoluteUrl) => string|null,  // slug for a same-version doc page
// }
```

`title` is the article `<h1>` (fallback: `<title>` minus the site suffix), `description` the
`<meta name="description">` content. `markdown` is GitHub-flavored markdown the reader renders:

- extract the `theme-doc-markdown` element (fallback `<article>`), dropping breadcrumbs, the
  mobile TOC, `theme-doc-footer`, script/style/svg/button/iframe/form and copy buttons;
- `h1`..`h6` → ATX headings (drop the `hash-link` anchors), `p` → paragraphs, `hr` → `---`;
- `pre > code` (Prism `token-line` + `<br>`) → fenced code with the `language-*` info string;
- `ul`/`ol`/`li` (nested) → `-` / `1.` lists with two-space nesting;
- `table` → GFM table, cells on one line, `|` escaped;
- `div.theme-admonition-<type>` → `> **<heading>**` blockquote containing the converted content;
- inline `code`, `strong`/`b`, `em`/`i`, `del`/`s`, `br`, `kbd`, `sub`/`sup`;
- links: same-version doc page → `[text](doc:<slug>)` (keep a trailing `#fragment`), same-page
  `#id` unchanged, cross-version and external http(s) URLs kept absolute, links that resolve to
  no http(s) URL reduced to their text;
- images → `*[image: alt]*` (the reader has no image pane);
- `description` is sanitized: the live site's meta description is the literal `<!--` on most
  pages, so a value containing markup/comment markers becomes `''`;
- plain text is entity-decoded, whitespace collapsed outside code; HTML comments dropped.

The output must contain **no raw HTML tags/JSX outside fenced code**, balanced code fences,
single blank lines between blocks, and exactly one trailing newline.

### 3.3 `lib/official.js` (A)

```js
export function createOfficialDocs(options)
// options: { baseUrl, version, cacheDir, ttlMs, docTtlMs, timeoutMs, logger, fetchImpl? }
// returns {
//   index({ refresh } = {}) -> Promise<Catalog>,
//   read(slug) -> Promise<Document|null>,
// }
```

Catalog:

```json
{"ok":true,
 "source":"paimon.apache.org",
 "baseUrl":"https://paimon.apache.org",
 "version":"master",
 "versions":[{"version":"2.1","label":"stable (2.1)","url":"https://paimon.apache.org/docs/2.1"}],
 "builtAt":"2026-11-03T09:00:00Z",
 "stale":false,
 "warnings":[],
 "sections":[{"key":"concepts","title":"Concepts","order":1,"count":25}],
 "docs":[{"slug":"concepts-basic-concepts","title":"Basic Concepts","section":"concepts",
          "group":"Core Concepts","order":2,"url":"/docs/master/concepts/basic-concepts"}]}
```

- The catalog is the **official sidebar tree**: crawl `GET <baseUrl>/docs/<version>/`, parse the
  sidebar, then for every category link fetch that category page and read the same category's
  children from its sidebar (a category page renders its own subtree); recurse into nested
  categories. This yields the official order, titles, nesting (`group` = immediate parent
  category label) and URLs. Documents outside the sidebar are recovered from
  `<baseUrl>/docs/<version>/sitemap.xml`; fetch each one for its title and append it to the
  section matching its URL prefix (fallback section `overview`).
- `slug` = version-relative URL path (`/concepts/basic-concepts` → `concepts-basic-concepts`,
  `/` → `index`) through `slugify`; unique, `^[a-z0-9][a-z0-9-]{0,63}$`.
- `index()` caches the catalog at `<cacheDir>/catalog-<version>.json` for `ttlMs`. A failed
  refresh returns the cached catalog with `stale: true` and a warning; with no cache it rejects
  with `Error.code = "DOCS_OFFLINE"`.
- `read(slug)` looks the document up in the catalog, GETs its page, runs
  `convertDocPage(html, { pageUrl, resolveLink })`, and caches the result at
  `<cacheDir>/doc-<version>/<slug>.json` for `docTtlMs`. Unknown slug → `null`; transport
  failure with no cached copy rejects with `Error.code = "DOC_UNAVAILABLE"`. Stale cached
  documents are served on failure.
- Only `node:` builtins and relative imports. Set a descriptive `user-agent`
  (`dsh-paimon-docs/<pkg version>`), `AbortSignal.timeout(timeoutMs)`, at most 8 concurrent
  requests and one retry per URL. Per-request failures on category pages become warnings, not
  a failed catalog, unless the root page itself cannot be read.
- `resolveLink` returns the slug when the URL is the same version under `<baseUrl>/docs/<version>/`
  and the page is in the catalog; otherwise `false`/`null` so the converter keeps the absolute URL.

---

## 4. HTTP routes (Lead produces, C calls)

Registered on `ctx.webServer`; paths below are absolute, the browser calls them
relatively (no leading slash): `fetch('paimon/status')`.

| method | path | answer |
| --- | --- | --- |
| GET | `/paimon/status` | Status |
| GET | `/paimon/versions?refresh=1` | Versions |
| POST | `/paimon/install` `{"version":"2.1.0"}` | `{"ok":true,"job":InstallJob}` or `{"ok":false,"error":{"code","message"}}` |
| GET | `/paimon/install` | `{"ok":true,"job":InstallJob}` |
| POST | `/paimon/uninstall` | `{"ok":true,"status":Status}` |
| GET | `/paimon/settings` | `{"ok":true,...WarehouseSettings}` |
| POST | `/paimon/settings` `{"defaultWarehouse":"/data/warehouse"}` or `{"defaultWarehouse":null}` | `{"ok":true,...WarehouseSettings,"created":false}` or 400 `{"ok":false,"error":{"code":"invalid-warehouse","message":"..."}}` |
| GET | `/paimon/docs` (`?refresh=1` bypasses the cache) | `{"ok":true, ...Catalog}` |
| GET | `/paimon/docs/<slug>` | `{"ok":true,"slug","title","description","section","group","url","markdown"}` or 404 `{"ok":false,"error":{...}}` or 502 `{"ok":false,"error":{"code":"docs-unavailable"}}` |

All answers are `application/json; charset=utf-8`, `cache-control: no-store`. Errors use the
shape `{"ok":false,"error":{"code":"...","message":"..."}}` with status 400/404/409/500/502.
Every route is behind `ctx.connection.requestRejection(req)`.

---

## 5. Tools (Lead produces)

- `paimon` — one tool, `action` discriminator over the runner ops above (including
  `alter_table`, whose `changes` array is normalized per change kind before it reaches the
  runner), plus `warehouse`/`catalogOptions`/`database`/`identifier` fields.
- `pypaimon_runtime` — `action`: `status` | `versions` | `install` | `uninstall`.
- `paimon_docs` — `action`: `list` (optional `section`, `query`, `limit`) | `read` (`slug`).
  The tool reads the same live catalog the panel does and reports `source`, `version`,
  `builtAt`, and the official `url` of a document.

Tool results are JSON; failures are returned as tool errors with the runtime message.

---

## 6. Removed build step

`lib/docs.js`, `scripts/gen_docs.py`, `docs/index.json` and `docs/<slug>.md` are deleted.
`package.json` loses `scripts.docs` / `prepack`, the `docs/*` files entries and the `docsDir`
config; the Bundle ships no documentation payload at all. `<dataDir>/docs-cache` is runtime
cache, not a build artifact, and deleting it only costs one refresh.

