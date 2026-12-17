---
description: "Apache Paimon for DeepSeek Harness: a managed pypaimon environment, table tools over a pinned warehouse, and the complete official documentation read live from paimon.apache.org."
kind: "package-bundle"
---

![Paimon](../../docs/static/paimon-simple.png)

# `@apache/dsh-paimon`

[![License](https://img.shields.io/badge/license-Apache%202-4EB1BA.svg)](https://www.apache.org/licenses/LICENSE-2.0.html)

**Paimon Lake** is the DeepSeek Harness bundle for Apache Paimon. It gives an agent a working
pypaimon environment and a CRUD surface over Paimon tables, a sidebar panel that reads the whole
Apache Paimon documentation live from the official site, and a Settings section that manages that
environment. It is built on this repository's `paimon-python` module.

Apache Paimon is a lake format for streaming and batch workloads. This bundle does not replace
the Paimon engine integrations: it runs the Python API (`pypaimon`) the same way a notebook would,
and it reads the official documentation from https://paimon.apache.org.

## Summary

One Host row (`id: paimon`) owns three model-facing tools (`paimon`, `pypaimon_runtime`,
`paimon_docs`), one sidebar panel (**Paimon Lake**, the documentation reader), and one Settings
section (**Paimon**, the runtime and warehouse). The tools, the panel, and the settings page are
faces of the same Host objects — `lib/runtime.js` for the environment and `lib/official.js` for
the documentation — so an install started from the page is the install the agent's tool performs,
and the panel and the agent read the same documentation catalog.

The environment is private to the plugin: it creates its own virtualenv under `~/.dsh/paimon`
(or `$DSH_HOME/paimon`), installs the pypaimon release you pick, and reports the same status to
both callers. Nothing is imported from the user's global Python.

## Table of Contents

- [Use this bundle](#use-this-bundle)
- [Understand the implementation](#understand-the-implementation)
- [Further Exploration](#further-exploration)
- [Model Experience](#model-experience)
- [Known Limitations and Deferred Work](#known-limitations-and-deferred-work)
- [Dev Note](#dev-note)
- [License](#license)

-----

<a id="use-this-bundle"></a>
## Use this bundle

### Install

This package is `private` and is installed from the checkout as a linked bundle; there is no npm
release. In the Harness, call `plugin_manager` with `action: install_bundle` and the absolute
package directory as `target`:

```json
{"action": "install_bundle", "target": "/path/to/paimon/paimon-python/dsh-plugin"}
```

The bundle links into the active profile, so the files in this directory are what the Harness
loads. A linked bundle is not hot-reloaded: restart the Harness after changing Host code
(`index.js`, `lib/`, `runner/`), and reopen the page after changing `client.js`.

The package is `@apache/dsh-paimon`, its Loader row id is `paimon`, its HTTP prefix is `/paimon`,
and its private environment lives in `~/.dsh/paimon` (or `$DSH_HOME/paimon`; see `dataDir`).

After installing:

1. **Settings → Paimon → Install** creates the private venv and installs pypaimon (about a
   minute; it downloads PyArrow, pandas, and polars).
2. The left sidebar shows a **Paimon Lake** panel icon that opens the documentation reader.
   The first open builds a local catalog of the official sidebar (about two seconds).
3. The `paimon` tool is ready as soon as the install finishes; no restart is needed for that.

Requirements: a DSH profile with the Web UI, a Python 3 interpreter on `PATH` (or `pythonPath` in
the config), and network access for the pypaimon install and for the documentation crawl.

### What it adds

| Surface | Capability |
| --- | --- |
| Tool `paimon` | `list_databases`, `list_tables`, `get_table`, `create_database`, `drop_database`, `create_table`, `alter_table` (add/drop/rename columns, column types/comments/nullability, table comment, table options), `drop_table`, `read`, `aggregate` (count / sum / avg / min / max / countDistinct, optional groupBy + filter + orderBy + limit), `write` (append / overwrite / partition overwrite / create-if-missing), `delete`, `truncate`, `list_snapshots` over the pinned default warehouse. |
| Tool `pypaimon_runtime` | `status`, `versions`, `install`, `uninstall` for the pypaimon package the plugin runs on. |
| Tool `paimon_docs` | `list` / `read` over the **whole Apache Paimon documentation**, read live from `paimon.apache.org` (all official sections in official sidebar order — Concepts, Append Table, Primary-Key Table, Multimodal Table, Flink, Spark, PyPaimon & AI, ecosystem, CDC ingestion, maintenance, program API, migration, Iceberg compatibility, project, learn-Paimon — plus the pages reachable only from the sitemap: 221 documents across 16 sections on `master`). `list` filters by `section` / `query` / `limit`; `read` returns the page as markdown plus its official URL. |
| Sidebar panel | **Paimon Lake** (`sidebar.panellist` icon → `main` panel): a two-column documentation reader for the official site — sections and subgroup labels in the official order, per-section counts, cross-section search (title, group, section, description), rendered markdown with code blocks and copy, `doc:` cross-links, a Live link to `paimon.apache.org`, a catalog refresh action, English/Chinese UI. |
| Settings page | **Paimon** section: environment status, PyPI version list, one-click install/switch with a live pip log, uninstall, and a **default warehouse** field (save/clear; every tool call reads and writes there, because the warehouse is pinned). |

### Configuration

Every value is optional and has a default; the plugin validates the row and applies the defaults
itself. The plugin's `config` is a Standard Schema object, so the generic plugin-config form in
Settings → Plugins cannot project a form for it (`Config.listConfigs` reports `unsupported`);
edit the bundle row's `config` in the profile YAML, or use the Paimon page, which surfaces the
effective values.

```yaml
- id: paimon
  name: '@apache/dsh-paimon'
  config:
    # empty: all defaults
    defaultWarehouse: null
```

| Field | Default | Meaning |
| --- | --- | --- |
| `pythonPath` | `null` | Base interpreter for the private venv; `null` discovers `python3` on `PATH`. |
| `dataDir` | `null` | Where the environment lives; `null` resolves `$DSH_HOME/paimon` or `~/.dsh/paimon`. |
| `docsBaseUrl` | `https://paimon.apache.org` | The official documentation site. |
| `docsVersion` | `master` | Documentation version to read: `master`, `2.1`, `2.0`, `1.4`, … |
| `docsCacheDir` | `null` | Catalog and page cache; `null` resolves `<dataDir>/docs-cache`. |
| `docsCacheTtlMs` | `21600000` | Catalog cache lifetime (6 hours); fetched pages cache for 7 days. |
| `docsTimeoutMs` | `20000` | Per-request timeout while crawling the official site. |
| `defaultWarehouse` | `null` | The one warehouse every tool call uses while the warehouse is pinned. |
| `pinWarehouse` | `true` | `true` ignores a per-call `warehouse` argument and always uses the default warehouse. |
| `defaultDatabase` | `default` | Database assumed when a call omits `database`. |
| `maxRows` | `200` | Default row limit for `read` (the tool caps any limit at 10000). |
| `requestTimeoutMs` | `120000` | Timeout for one runner invocation. |
| `installTimeoutMs` | `900000` | How long an install may run before the tool reports it as still running. |

Environment state lives in `<dataDir>/venv`, `<dataDir>/state.json` (the installed pypaimon
version), and `<dataDir>/settings.json` (the warehouse chosen in Settings). Removing that
directory resets the plugin to "no pypaimon installed" and drops the warehouse choice.
Documentation state is only the cache in `<dataDir>/docs-cache`: removing it costs one fresh
crawl, never data.

`defaultWarehouse` has two sources: the field in **Settings → Paimon → Warehouse** (persisted in
`<dataDir>/settings.json`, editable at runtime) and the bundle row's `config.defaultWarehouse`.
The Settings value wins; clearing it falls back to the config value.

### Warehouse pinning

With the default `pinWarehouse: true`, one warehouse is the **only** warehouse the `paimon` tool
ever addresses: a per-call `warehouse` argument is ignored, the ignored value is reported as a
tool warning, and every result carries the warehouse that was actually used. This is what keeps
reads and writes in the directory chosen in Settings even when a caller passes a different path.

Saving the setting creates the directory when it does not exist yet. A storage URI (`s3://…`,
`oss://…`) is accepted verbatim, while a local path is expanded (`~`), resolved, and validated
(an existing file is refused with a clear error).

Set `pinWarehouse: false` to restore the permissive behaviour: the per-call argument wins, then
Settings, then `config.defaultWarehouse`.

### Table semantics the tools respect

- An **append** table (no primary key) keeps every written row; writing twice writes twice.
- A **primary-key** table merges by key, so writing an existing key updates that record and
  `paimon` `delete` removes it. Delete first resolves which requested keys actually exist (a
  missing key reports `rowCount: 0` rather than materialising a phantom row), then:
  - writes a tombstone row kind (`-D`) when the table declares `rowkind.field`, otherwise
  - rewrites the table without the deleted rows — one `OVERWRITE` snapshot. That is correct but
    proportional to table size; configure `rowkind.field` at `create_table` time for
    constant-cost deletes, and do not use `delete` on very large primary-key tables without it.
- `alter_table` evolves the schema without rewriting data: one commit carries every requested
  change, existing Parquet files untouched, and old rows read back as null for a newly added
  column. Supported changes are add/drop/rename column, update column type, update column
  comment, update column nullability, update table comment, and set/remove table option. An add
  can place the column with `after` or `first`. Paimon's schema rules are enforced by pypaimon
  and surface as `ValidationError`: no dropping, renaming, or retyping a partition or primary-key
  column; no NOT NULL column added to a table that already holds rows; immutable options (bucket,
  primary key, partition keys, …) cannot change once the table has snapshots.
- A **data-evolution** append table (`data-evolution.enabled=true`, `row-tracking.enabled=true`,
  `bucket=-1`, no primary key) can be created, appended to, and read; `get_table` reports
  `mode: "data-evolution"`. Writing rows that omit some columns writes nulls for them — the
  row-id-addressed partial-column update that data evolution allows needs system row-id columns,
  which this tool does not expose.
- `delete` refuses append and data-evolution tables with an actionable message: use `write` with
  `mode: "overwrite"` (whole table or one partition) instead.

### Statistics stay inside the tool

`read` returns rows, so counts, sums, averages, min/max, distinct counts and per-group figures
belong to `aggregate` — the tool answers them in one call instead of an agent scanning rows and
reducing them itself:

```jsonc
{"action":"aggregate","identifier":"demo.events",
 "groupBy":["dt"],
 "aggregations":[{"op":"count"},
                 {"op":"sum","field":"amount","as":"total"},
                 {"op":"avg","field":"amount","as":"avg_amount"}],
 "orderBy":{"field":"total","direction":"desc"},"limit":100}
```

`count` with no `field` counts rows (with a `field` it counts non-null values); `sum`/`avg`
require a numeric column; `min`/`max`/`countDistinct` accept any column. `filter` reuses the
`read` predicate grammar and is pushed down whenever pypaimon can serve it. Groups come back
sorted by their keys, or by `orderBy` (a grouped column or an aggregate alias) for top-N. DOUBLE
sums and averages are rounded to 6 decimals to drop binary floating-point noise; DECIMAL
aggregates are returned as exact decimal strings. The result reports `scannedRows`, `totalGroups`
and `truncated`, and one call may scan at most 5,000,000 rows — narrow it with a `filter` beyond
that.

Results are bounded at 60,000 characters of JSON; a larger answer is cut and marked with a
warning that names the way to narrow it (smaller `limit`, a `projection`, or one identifier).
`read` and `aggregate` set `truncated` when the limit cut the answer. `delete` (1000) and
`list_snapshots` (20) are capped by `limit` **without** a truncation flag, so raise `limit` when
a count lands exactly on its default.

### Documentation source

Nothing is generated at build time and no page copy is bundled. The Host reads the official
documentation site — `https://paimon.apache.org/docs/<docsVersion>/` — and reconstructs the
sidebar from it:

1. Fetch the docs root, parse the `<nav aria-label="Docs sidebar">` tree (15 top-level sections
   on `master`).
2. For every category, fetch that category's own page and read its rendered subtree, recursing
   into nested categories. This reproduces the exact official titles, grouping, nesting and
   order — including categories collapsed on the root page. About four category pages are
   needed per section; the whole `master` catalog is 66 requests (root + 60 category pages +
   sitemap + 4 orphan pages), ~1.8–2.2 s cold.
3. Reconcile against `<docsVersion>/sitemap.xml` so published pages that are missing from the
   sidebar are still reachable (on `master`: the overview root, `/versions`, the REST
   semantic-views page and the Flink procedures/permissions page; 221 documents in total, which
   the panel groups into 16 sections — the 15 official top-level sections plus an `Overview`
   section holding the documentation root and the versions page).
4. Cache the catalog at `<docsCacheDir>/catalog-<version>.json` for `docsCacheTtlMs`; document
   pages are fetched on demand, converted, and cached at `doc-<version>/<slug>.json` for a week.
   A failed refresh serves the cached catalog marked `stale`; with no cache at all the panel
   shows the network error and a Retry button (the route answers 502 `docs-offline`).

The available versions come from the site's version dropdown and are cached with the catalog:
`master (2.2-SNAPSHOT)`, `2.1 (stable)`, `2.0`, `1.4`, `1.3`, `1.2`, `1.1`.

The catalog is the same for both readers: the sidebar panel gets it from `GET /paimon/docs`
(or `?refresh=1`) and the `paimon_docs` tool awaits the same `index()`/`read()` calls, so the
agent and the page always agree on titles, slugs and order.

### Runner protocol and pypaimon version support

Every table operation runs out of process, one request per call:

```text
paimon tool (index.js)
  → lib/runtime.js  run(request)                 Host side, node:child_process
    → <dataDir>/venv/bin/python -u runner/paimon_runner.py
      → pypaimon (pinned version)                  JSON request on stdin, JSON envelope on stdout
```

The runner reads exactly one UTF-8 JSON object from stdin until EOF, writes exactly one JSON
envelope on stdout, logs only to stderr, and exits 0 whenever an envelope was written —
including `ok:false`. Errors carry `type` (`ValidationError`, `UnsupportedError`, `PaimonError`,
`RuntimeError`) and a message with no raw traceback; the traceback is kept in the envelope for
diagnosis, not printed into the turn.

The runner is version-tolerant: it targets pypaimon `2.1.0` and feature-detects the older
releases that the Settings page can install.

- **2.1.0** (current release): every action, verified end to end.
- **1.2/1.3/1.4**: create/read/write/delete/truncate/get_table work through feature detection;
  `get_table` and `list_snapshots` fall back to per-id snapshot reads because those releases
  have no `SnapshotManager.list_snapshots`. Anything genuinely missing answers
  `UnsupportedError` naming the pypaimon release, never a bare traceback.
- Version discovery tries the PyPI JSON API, then `python -m pip index versions pypaimon`
  (the same network path the install uses), then a bundled known-release list; the answer never
  goes empty and `status` never touches the network.

-----

<a id="understand-the-implementation"></a>
## Understand the implementation

<details>
<summary>Implementation internals — click to expand</summary>

This section explains how the bundle realizes the behavior above; the observable contract is
covered in [Use this bundle](#use-this-bundle).

### Code map

```text
index.js                 Host half: Config schema, three tools, route injection
lib/runtime.js           pypaimon environment: interpreter, venv, install job, runner invocation
lib/python.js            interpreter discovery, bounded process execution, byte tails
lib/routes.js            the /paimon HTTP prefix both pages call
lib/official.js          official-site docs source: sidebar crawl, catalog cache, page reader
lib/sidebar.js           Docusaurus sidebar / versions / sitemap parsers
lib/html-to-markdown.js  one documentation page → reader-safe markdown
lib/html.js              tolerant HTML parser + tree helpers (the bundle has no DOM)
runner/paimon_runner.py  Python side: catalog and table CRUD over pypaimon
client.js                Web UI: sidebar docs panel (main) + Settings runtime section
locale/                  bundle metadata (title, description) in English and Chinese
dev/                     node:test harnesses for the docs parsers/converters (not shipped)
runner/dev/              acceptance harnesses for the runner and the Host half (not shipped)
```

Everything except `node:` builtins is a relative import: a linked bundle resolves nothing else,
so the Host half has no third-party dependency and the client half is one module the Web UI
loads.

### Environment lifecycle

The runtime discovers a base interpreter (`pythonPath`, then `python3` on `PATH`), creates the
venv once, and keeps the selected pypaimon version in `state.json`. An install is a background
job with a bounded pip log; the Settings page polls it, and the `pypaimon_runtime` tool waits for
it up to `installTimeoutMs` before answering "still running". Only one install or uninstall runs
at a time. `uninstall` removes pypaimon from the venv and leaves the rest of the environment
alone, so table operations fail with an actionable status instead of a traceback.

The interpreter and installed version are cached in memory and re-probed when a call could have
changed them, so `status` is a cheap read and an install is visible to the next tool call without
a restart.

### HTTP surface

The two Web pages cannot call Host services directly, so `lib/routes.js` serializes the same
Host objects behind one same-origin prefix. Every route sits behind the composition's connection
trust fence, exactly like the shipped Web plugins.

| Route | Methods | Purpose |
| --- | --- | --- |
| `/paimon/status` | `GET` | Interpreter, venv, installed pypaimon, readiness, effective config. |
| `/paimon/settings` | `GET`, `POST` | Read or update the default warehouse (`null` clears). |
| `/paimon/versions` | `GET` | Installable pypaimon versions (`?refresh=1` bypasses the cache). |
| `/paimon/install` | `GET`, `POST` | Read the install job, or start installing a version. |
| `/paimon/uninstall` | `POST` | Remove pypaimon from the venv. |
| `/paimon/docs` | `GET` | Documentation catalog (`?refresh=1` re-crawls). |
| `/paimon/docs/<slug>` | `GET` | One document as markdown plus its official URL. |

Bodies are JSON and capped at 16 KiB; error answers are `{ ok: false, error: { code, message } }`
with stable codes (`docs-offline`, `doc-unavailable`, `doc-not-found`, `invalid-warehouse`, …)
so the pages can render a message and a Retry action instead of an empty state.

### Documentation pipeline

The site is the source of truth, so the parsers key off the stable Docusaurus surface
(`theme-doc-*`, `menu__link*`, the `aria-label="Docs sidebar"` nav) and the converter works on
the server-rendered HTML: breadcrumbs, table of contents, edit footer, copy buttons and hash
links are dropped; headings, tables, nested lists, admonitions (as blockquotes) and Prism code
blocks (language preserved) become GitHub-flavored markdown; same-version links become
`doc:<slug>` links the panel can follow, external links stay absolute, and images become
`*[image: alt]*` captions. The markdown renderer in `client.js` does the rest (code copy, `doc:`
navigation, tables, search).

Catalog and pages are cached independently, so a refresh of the sidebar never invalidates a
document body, and a document read is a single HTTP request per page. A failed refresh serves the
cached catalog with `stale: true`; a failed page read serves the cached page when one exists.

### Design concept

One Host object per capability, three surfaces. Tools and pages do not own state: the runtime
owns the environment and the settings, the docs source owns the catalog and the cache, and the
routes are pure serialization. That is why an install started in the page is the install the
agent's tool performs, and why the panel and the tool answer the same catalog.

</details>

-----

<a id="further-exploration"></a>
## Further Exploration

- [Apache Paimon documentation](https://paimon.apache.org/docs/master/) — the same pages this
  bundle reads at runtime; the docs panel and the `paimon_docs` tool reproduce their order.
- [pypaimon](../../README.md) — the Python package the runner drives.
- [CONTRACT.md](CONTRACT.md) — module contracts, the runner protocol, and the workstream split
  this bundle was built against.
- [dev/fixtures](dev/fixtures) — saved live pages that keep the parsers and the converter
  testable offline.
- [Paimon contributing guide](https://paimon.apache.org/docs/master/project/contributing/) —
  how to propose changes to this plugin.

-----

<a id="model-experience"></a>
## Model Experience

The model sees three tools and this guidance:

- **`paimon` for data, `aggregate` for statistics.** The tool description says reads return rows
  and statistics belong to `aggregate`, and warns against writing Python, shell, or SQL scripts
  to query the lake — every read and every statistic is available in one call.
- **The warehouse is a fact, not an argument.** Because the warehouse is pinned, the tool says
  so: a per-call `warehouse` is ignored with a warning, and every result states the warehouse
  that was actually used. The tool refuses to guess when no default warehouse is configured and
  points at Settings → Paimon → Warehouse.
- **Errors are actionable text.** `ValidationError` messages name the field and the accepted
  vocabulary; `UnsupportedError` names the installed pypaimon release; install failures quote the
  last lines of the pip log. The model never sees a bare traceback.
- **Documentation is a tool, not context.** `paimon_docs` starts with `list` (filterable by
  section or query) and then `read`; the catalog is cached after the first call, so a follow-up
  read is fast. The panel shows the same documents, so a user and the agent can be looking at the
  same page.
- **Bounded answers.** Results are cut at 60,000 characters with a warning that names the
  narrowing move; large scans report `truncated` and `scannedRows` instead of pretending to be
  complete.

-----

<a id="known-limitations-and-deferred-work"></a>
## Known Limitations and Deferred Work

- **The docs panel needs the network the first time.** The catalog and pages come from
  `paimon.apache.org`; the cache makes later reads offline-capable, and a stale cache is served
  when the site is unreachable. A cold start with no network shows a Retry error.
- **One docs version at a time, and no history stack.** `docsVersion` selects it (`master` by
  default); the panel shows the version and links to it, but no version picker is wired yet, and
  navigation beyond `doc:` links does not keep a back stack.
- **The converter depends on the site's markup.** If upstream changes its Docusaurus classes,
  the parsers may need an update. The saved pages under `dev/fixtures/` make that visible
  offline.
- **No image pane.** Diagrams are rendered as `*[image: alt]*` captions.
- **No full-text search over page bodies.** The panel searches catalog metadata (title, group,
  section, description); reading a page is a separate step.
- **`delete` on a primary-key table without `rowkind.field` rewrites the table** (one `OVERWRITE`
  snapshot, proportional to table size) — see the semantics section above.
- **Data-evolution partial-column updates are not exposed.** They need system row-id columns.
- **`alter_table` cannot change partition or primary-key columns** (drop, rename, retype):
  Paimon rejects it and the tool answers `ValidationError`. Retype/rename of ordinary columns,
  comments, nullability and mutable table options work; immutable options are refused once the
  table has a snapshot. Schema evolution on data-evolution tables was not exercised beyond what
  pypaimon allows there.
- **`delete` and `list_snapshots` stop at `limit` without a truncation flag** (1000 and 20 by
  default); `read` and `aggregate` do report `truncated`.
- **The Web UI was verified headlessly, not visually.** The routes, payloads, localization and
  rendered content were checked against the real data; the pixels, real font metrics, and
  light/dark contrast were not inspected from a browser. The panel follows the host's own page
  and settings rules.
- **The plugin config has no generated form.** The `config` is a Standard Schema object, so
  Settings → Plugins cannot project a form for it; edit the profile YAML or use the Paimon page.
- **No npm release.** The package is `private` and is installed by link from the checkout.

-----

<a id="license"></a>
## License

The code in this repository is licensed under the [Apache Software License 2](../../LICENSE).

Apache Paimon and the Paimon logo are trademarks of the Apache Software Foundation. The bundle's
icon is the official Paimon mark, copied from this repository's
[`docs/static/favicon_blue.svg`](../../docs/static/favicon_blue.svg) — no redrawn artwork.
