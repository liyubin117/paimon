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
 * lib/official.js — the runtime source of the official Apache Paimon documentation.
 *
 * Nothing under this module is generated at build time. The catalog is crawled from the
 * live docs site: the root page gives the 15 official sections, each category page renders
 * that category's own subtree, and nested categories are followed recursively. Pages that
 * the sidebar does not list are recovered from the generated sitemap and appended to the
 * section matching their URL prefix (fallback section `overview`). The catalog and every
 * fetched page are cached under the runtime data directory.
 *
 * Public surface (see CONTRACT.md section 3.3):
 *   createOfficialDocs({ baseUrl, version, cacheDir, ttlMs, docTtlMs, timeoutMs, logger,
 *                        fetchImpl? }) →
 *     { index({ refresh }?) → Promise<Catalog>, read(slug) → Promise<Document|null> }
 *
 * Plain ESM, `node:` builtins only — never import `@deepseek-ai/*` or npm packages.
 */

import { mkdir, readFile, writeFile } from 'node:fs/promises';
import path from 'node:path';

import { absoluteUrl, findFirst, parseHtml, textContent } from './html.js';
import { convertDocPage } from './html-to-markdown.js';
import { parseSidebar, parseSitemap, parseVersions, slugify } from './sidebar.js';

const DEFAULT_BASE_URL = 'https://paimon.apache.org';
const DEFAULT_VERSION = 'master';
/** Catalog cache lifetime when the caller does not pass one (6 hours). */
const DEFAULT_TTL_MS = 6 * 60 * 60 * 1000;
/** Page timeout when the caller does not pass one. */
const DEFAULT_TIMEOUT_MS = 20_000;
/** The site tolerates this many parallel requests; stay below it. */
const MAX_CONCURRENCY = 8;
/** Deepest category nesting the crawler follows (observed maximum on master is 4). */
const MAX_CATEGORY_DEPTH = 5;
/** A category page is ~25-50 KiB; one request is retried once. */
const REQUEST_ATTEMPTS = 2;
/** Fallback section for sitemap pages outside every official section. */
const OVERVIEW_SECTION = 'overview';
/** Descriptive user-agent sent with every request. */
const USER_AGENT = 'dsh-paimon-docs/0.1 (+https://paimon.apache.org)';
const SLUG_PATTERN = /^[a-z0-9][a-z0-9-]{0,63}$/;
/** The site's own search page is in the sitemap but is not documentation. */
const SEARCH_PATH = '/search';

/**
 * Extract `message` from an unknown thrown value.
 * @param error - thrown value.
 * @returns a short message.
 */
function messageOf(error) {
  if (error instanceof Error) return error.message;
  return String(error);
}

/**
 * Build an `Error` carrying a stable machine-readable code.
 * @param message - human-readable message.
 * @param code - `error.code` value.
 * @returns the error.
 */
function codedError(message, code) {
  const error = new Error(message);
  error.code = code;
  return error;
}

/**
 * Positive finite number or a default.
 * @param value - candidate.
 * @param fallback - value used when the candidate is not a positive finite number.
 * @returns the resolved number.
 */
function positiveNumber(value, fallback) {
  return typeof value === 'number' && Number.isFinite(value) && value > 0 ? value : fallback;
}

/**
 * Collapse label/title text.
 * @param value - raw text.
 * @returns the normalized text.
 */
function cleanText(value) {
  return String(value ?? '').replace(/\s+/g, ' ').trim();
}

/**
 * Run a worker over items with bounded concurrency, preserving the input order.
 * @param items - input items.
 * @param limit - maximum in-flight workers.
 * @param worker - async worker.
 * @returns results in input order.
 */
async function mapLimit(items, limit, worker) {
  const results = new Array(items.length);
  let next = 0;
  const runners = [];
  const count = Math.min(limit, items.length);
  for (let runnerIndex = 0; runnerIndex < count; runnerIndex += 1) {
    runners.push((async () => {
      for (;;) {
        const index = next;
        next += 1;
        if (index >= items.length) return;
        results[index] = await worker(items[index], index);
      }
    })());
  }
  await Promise.all(runners);
  return results;
}

/**
 * Read every `<loc>` document from the sitemap, or `null` when the sitemap cannot be read.
 * @param client - HTTP client.
 * @param sitemapUrl - absolute sitemap URL.
 * @returns the parsed XML, or `null`.
 */
async function readSitemapText(client, sitemapUrl) {
  try {
    const page = await client.fetchText(sitemapUrl);
    return page.text;
  } catch {
    return null;
  }
}

/**
 * Read the article `<h1>` of a page, falling back to its `<title>`.
 * @param html - page HTML.
 * @returns the title, or an empty string.
 */
function pageTitle(html) {
  const root = parseHtml(html);
  const heading = findFirst(root, (element) => element.tag === 'h1');
  const fromHeading = heading === null ? '' : cleanText(textContent(heading));
  if (fromHeading !== '') return fromHeading;
  const title = findFirst(root, (element) => element.tag === 'title');
  return title === null ? '' : cleanText(textContent(title));
}

/**
 * Force and return a unique slug inside the 64-character contract.
 * @param base - slug candidate.
 * @param used - set of already used slugs.
 * @returns a slug that is not in `used`; the caller records it.
 */
function uniqueSlug(base, used) {
  let candidate = base;
  let suffix = 2;
  while (used.has(candidate)) {
    const tail = `-${suffix}`;
    candidate = `${base.slice(0, 64 - tail.length)}${tail}`;
    suffix += 1;
  }
  return candidate;
}

/**
 * Create the live documentation source.
 * @param options - `{ baseUrl, version, cacheDir, ttlMs, docTtlMs, timeoutMs, logger, fetchImpl? }`.
 * @returns `{ index, read }`.
 */
export function createOfficialDocs(options = {}) {
  const fetchImpl = typeof options.fetchImpl === 'function'
    ? options.fetchImpl
    : (typeof fetch === 'function' ? fetch : null);
  if (fetchImpl === null) throw new Error('createOfficialDocs requires a fetch implementation');
  const logger = options.logger ?? {};

  let siteBase;
  try {
    siteBase = new URL(typeof options.baseUrl === 'string' && options.baseUrl.trim() !== ''
      ? options.baseUrl.trim()
      : DEFAULT_BASE_URL).href.replace(/\/+$/, '');
  } catch {
    siteBase = DEFAULT_BASE_URL;
  }
  const version = typeof options.version === 'string' && options.version.trim() !== ''
    ? options.version.trim()
    : DEFAULT_VERSION;
  /** Cache file names may not leave `cacheDir`, whatever version the caller supplied. */
  const cacheVersion = version.replace(/[^A-Za-z0-9._-]+/g, '-');
  const cacheDir = typeof options.cacheDir === 'string' && options.cacheDir.trim() !== ''
    ? path.resolve(options.cacheDir)
    : null;
  const ttlMs = positiveNumber(options.ttlMs, DEFAULT_TTL_MS);
  const docTtlMs = positiveNumber(options.docTtlMs, ttlMs);
  const timeoutMs = positiveNumber(options.timeoutMs, DEFAULT_TIMEOUT_MS);
  const docsRoot = `${siteBase}/docs/${version}/`;
  const docsRootPath = new URL(docsRoot).pathname;
  const siteOrigin = new URL(siteBase).origin;
  const source = new URL(siteBase).host;

  // ---- URLs -----------------------------------------------------------------

  /**
   * Resolve a sidebar href to a docs-relative path such as `/concepts/basic-concepts`.
   * @param value - href (site-absolute or absolute).
   * @returns the normalized path, or `null` when the URL is outside this docs version.
   */
  function docsRelativePath(value) {
    let url;
    try {
      url = value instanceof URL ? value : new URL(String(value), docsRoot);
    } catch {
      return null;
    }
    if (url.origin !== siteOrigin) return null;
    if (url.pathname === docsRootPath.replace(/\/$/, '')) return '/';
    if (!url.pathname.startsWith(docsRootPath)) return null;
    let relative = url.pathname.slice(docsRootPath.length - 1).replace(/\/{2,}/g, '/');
    if (relative.length > 1) relative = relative.replace(/\/+$/, '');
    return relative === '' ? '/' : relative;
  }

  /**
   * Slug of a docs-relative path (`/` becomes `index`).
   * @param relativePath - normalized docs-relative path.
   * @returns the slug.
   */
  function slugForPath(relativePath) {
    return relativePath === '/' ? 'index' : slugify(relativePath);
  }

  /**
   * Absolute URL of a sidebar href.
   * @param href - site-absolute or relative href.
   * @returns the absolute URL, or `null`.
   */
  function absoluteHref(href) {
    return absoluteUrl(href, docsRoot);
  }

  /**
   * The site path stored in the catalog (`/docs/master/...`, never absolute).
   * @param href - sidebar href or absolute URL.
   * @returns the path, or `null`.
   */
  function sitePath(href) {
    const absolute = absoluteHref(href);
    if (absolute === null) return null;
    try {
      return new URL(absolute).pathname;
    } catch {
      return null;
    }
  }

  // ---- HTTP -----------------------------------------------------------------

  /**
   * GET one page as text. One retry per URL; the caller decides whether a failure is fatal.
   * @param url - absolute URL.
   * @returns `{ text, url }` where `url` is the final URL after redirects.
   */
  async function fetchText(url) {
    let lastError = null;
    for (let attempt = 0; attempt < REQUEST_ATTEMPTS; attempt += 1) {
      try {
        const signal = typeof AbortSignal !== 'undefined' && typeof AbortSignal.timeout === 'function'
          ? AbortSignal.timeout(timeoutMs)
          : undefined;
        const response = await fetchImpl(url, {
          redirect: 'follow',
          headers: {
            accept: 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
            'user-agent': USER_AGENT,
          },
          signal,
        });
        if (response === null || typeof response !== 'object') {
          throw new Error('no response');
        }
        if (response.ok === false) throw new Error(`HTTP ${response.status}`);
        const text = await response.text();
        if (typeof text !== 'string') throw new Error('response body is not text');
        const finalUrl = typeof response.url === 'string' && response.url !== '' ? response.url : url;
        return { text, url: finalUrl };
      } catch (error) {
        lastError = error;
      }
    }
    throw new Error(`${url}: ${messageOf(lastError)}`);
  }

  const client = { fetchText };

  // ---- Catalog cache --------------------------------------------------------

  let cachedCatalog = null;
  let cacheLoaded = false;
  let catalogPromise = null;

  /**
   * Read the on-disk catalog cache once.
   * @returns the cached record, or `null`.
   */
  async function loadCachedCatalog() {
    if (cacheLoaded) return cachedCatalog;
    cacheLoaded = true;
    if (cacheDir === null) return null;
    try {
      const raw = JSON.parse(await readFile(catalogCachePath(), 'utf8'));
      const builtAtMs = Date.parse(raw?.builtAt);
      if (!Array.isArray(raw?.sections) || !Array.isArray(raw?.docs) || !Number.isFinite(builtAtMs)) {
        return null;
      }
      cachedCatalog = {
        builtAtMs,
        record: {
          builtAt: raw.builtAt,
          versions: Array.isArray(raw.versions) ? raw.versions : [],
          sections: raw.sections,
          docs: raw.docs,
          warnings: Array.isArray(raw.warnings) ? raw.warnings : [],
        },
      };
    } catch (error) {
      if (error?.code !== 'ENOENT') {
        logger.warn?.(`paimon: ignoring unreadable docs cache (${messageOf(error)})`);
      }
    }
    return cachedCatalog;
  }

  /**
   * Absolute path of the catalog cache file.
   * @returns the path.
   */
  function catalogCachePath() {
    return path.join(cacheDir, `catalog-${cacheVersion}.json`);
  }

  /**
   * Persist the catalog cache. A read-only cache only costs a refresh, never an error.
   * @param record - catalog record.
   * @returns a promise resolved when the write finished or failed.
   */
  async function saveCachedCatalog(record) {
    if (cacheDir === null) return;
    try {
      await mkdir(cacheDir, { recursive: true });
      await writeFile(catalogCachePath(), `${JSON.stringify(record, null, 2)}\n`, 'utf8');
    } catch (error) {
      logger.warn?.(`paimon: could not write the docs cache (${messageOf(error)})`);
    }
  }

  /**
   * Shape the public catalog object.
   * @param record - catalog record.
   * @param stale - whether the record is served because a refresh failed.
   * @param extraWarnings - warnings collected while failing to refresh.
   * @returns the Catalog.
   */
  function publicCatalog(record, stale, extraWarnings = []) {
    return {
      ok: true,
      source,
      baseUrl: siteBase,
      version,
      versions: record.versions,
      builtAt: record.builtAt,
      stale,
      warnings: extraWarnings.length === 0 ? record.warnings : [...record.warnings, ...extraWarnings],
      sections: record.sections,
      docs: record.docs,
    };
  }

  // ---- Catalog crawl --------------------------------------------------------

  /**
   * Find the category node with a given href inside a parsed sidebar.
   * @param items - parsed sidebar items.
   * @param href - the href to match.
   * @returns the category item, or `null`.
   */
  function findCategory(items, href) {
    const key = docsRelativePath(href);
    for (const item of items) {
      if (item.kind === 'category' && item.href !== null && docsRelativePath(item.href) === key) {
        return item;
      }
      const nested = findCategory(item.children, href);
      if (nested !== null) return nested;
    }
    return null;
  }

  /**
   * BFS-fetch every category page reachable from the official sections.
   *
   * Section pages render their own subtree, so the children of a category come from that
   * category's page. Nested categories that are collapsed there get their own page.
   * Per-page failures are warnings; only the root page is fatal, and that is handled by
   * {@link index}.
   *
   * @param sectionNodes - `{ node, section }[]` from the root sidebar.
   * @param warnings - warning sink.
   * @returns map of docs-relative category path to parsed sidebar (`null` for a failure).
   */
  async function crawlCategoryPages(sectionNodes, warnings) {
    const pages = new Map();
    const pending = [];
    const queued = new Set();
    for (const { node } of sectionNodes) {
      if (node.href === null) continue;
      const key = docsRelativePath(node.href);
      if (key === null || queued.has(key)) continue;
      queued.add(key);
      pending.push({ href: node.href, key, depth: 1 });
    }

    while (pending.length > 0) {
      const batch = [];
      const scheduled = new Set();
      while (pending.length > 0) {
        const item = pending.shift();
        if (pages.has(item.key) || scheduled.has(item.key)) continue;
        scheduled.add(item.key);
        batch.push(item);
      }
      if (batch.length === 0) break;
      const results = await mapLimit(batch, MAX_CONCURRENCY, async (item) => {
        try {
          const page = await fetchText(absoluteHref(item.href) ?? item.href);
          return { item, items: parseSidebar(page.text), error: null };
        } catch (error) {
          return { item, items: null, error };
        }
      });
      for (const result of results) {
        if (result.error !== null) {
          pages.set(result.item.key, null);
          warnings.push(`category ${result.item.href}: ${messageOf(result.error)}`);
          continue;
        }
        pages.set(result.item.key, result.items);
        const category = findCategory(result.items, result.item.href);
        if (category === null) {
          warnings.push(`category ${result.item.href}: its page did not list that category in the sidebar`);
          continue;
        }
        if (result.item.depth >= MAX_CATEGORY_DEPTH) continue;
        for (const child of category.children) {
          if (child.kind !== 'category' || child.href === null) continue;
          const childKey = docsRelativePath(child.href);
          if (childKey === null || childKey === result.item.key || pages.has(childKey) || queued.has(childKey)) continue;
          queued.add(childKey);
          pending.push({ href: child.href, key: childKey, depth: result.item.depth + 1 });
        }
      }
    }
    return pages;
  }

  /**
   * Replace a sidebar subtree's collapsed category children with the canonical children
   * parsed from each category's own page. A category whose page href repeats inside its own
   * subtree (Docusaurus renders a category and a nested category on the same generated
   * page) keeps the already-rendered children instead of recursing into that page again.
   *
   * @param node - sidebar item.
   * @param depth - nesting depth (sections start at 0).
   * @param pages - crawled category pages.
   * @param ancestors - docs-relative paths of the categories being expanded.
   * @returns an expanded copy of the tree.
   */
  function expandNode(node, depth, pages, ancestors) {
    if (node.kind !== 'category') return node;
    const key = node.href === null ? null : docsRelativePath(node.href);
    let children = node.children;
    if (key !== null && !ancestors.has(key)) {
      const items = pages.get(key);
      if (items !== undefined && items !== null) {
        const category = findCategory(items, node.href);
        if (category !== null) children = category.children;
      }
    }
    if (depth >= MAX_CATEGORY_DEPTH) return { ...node, children };
    const nextAncestors = key === null ? ancestors : new Set(ancestors).add(key);
    return {
      ...node,
      children: children.map((child) => expandNode(child, depth + 1, pages, nextAncestors)),
    };
  }

  /**
   * Test whether a list of collected entries already contains a document path.
   * @param entries - collected `{ href }` entries.
   * @param href - href to look for.
   * @returns true when the path is present.
   */
  function hasEntry(entries, href) {
    const key = docsRelativePath(href);
    return entries.some((entry) => docsRelativePath(entry.href) === key);
  }

  /**
   * Collect one category's documents in official order (category landing page first, then
   * its children). A category whose href is the first child's page does not get a separate
   * landing document; the leaf wins.
   *
   * @param node - category item.
   * @param isSectionRoot - true for the 15 top-level sections (their landing page has no group).
   * @param entries - output list of `{ href, label, group }`.
   */
  function collectCategory(node, isSectionRoot, entries) {
    const children = [];
    for (const child of node.children) {
      if (child.kind === 'doc') {
        if (child.href !== null) {
          children.push({ href: child.href, label: child.label, group: isSectionRoot ? null : node.label });
        }
      } else {
        collectCategory(child, false, children);
      }
    }
    if (node.href !== null && !hasEntry(children, node.href)) {
      entries.push({
        href: node.href,
        label: node.label,
        // A category landing page is itself the group label (e.g. "REST Catalog").
        group: isSectionRoot ? null : node.label,
      });
    }
    entries.push(...children);
  }

  /**
   * Append one document to the catalog if its slug is new.
   * @param entries - catalog docs.
   * @param usedSlugs - slug dedupe set.
   * @param section - owning section row (its `count` is the running order).
   * @param entry - `{ slug, title, group, url }`.
   */
  function pushDoc(entries, usedSlugs, section, entry) {
    if (usedSlugs.has(entry.slug)) return;
    usedSlugs.add(entry.slug);
    section.count += 1;
    entries.push({
      slug: entry.slug,
      title: entry.title,
      section: section.key,
      group: entry.group,
      order: section.count,
      url: entry.url,
    });
  }

  /**
   * Turn collected sidebar entries into catalog documents for one section.
   * @param sectionNode - expanded section node.
   * @param section - the section row.
   * @param entries - catalog docs.
   * @param usedSlugs - slug dedupe set.
   */
  function collectSection(sectionNode, section, entries, usedSlugs) {
    const collected = [];
    collectCategory(sectionNode, true, collected);
    for (const item of collected) {
      const relativePath = docsRelativePath(item.href);
      if (relativePath === null) continue;
      const url = sitePath(item.href);
      if (url === null) continue;
      pushDoc(entries, usedSlugs, section, {
        slug: uniqueSlug(slugForPath(relativePath), usedSlugs),
        title: item.label,
        group: item.group,
        url,
      });
    }
  }

  /**
   * Find or create the fallback `overview` section.
   * @param sections - section rows.
   * @returns the overview section.
   */
  function overviewSection(sections) {
    const existing = sections.find((section) => section.key === OVERVIEW_SECTION);
    if (existing !== undefined) return existing;
    const section = { key: OVERVIEW_SECTION, title: 'Overview', order: sections.length + 1, count: 0 };
    sections.push(section);
    return section;
  }

  /**
   * Owning section for an orphan page: the first URL path segment when it matches an
   * official section, `overview` otherwise.
   * @param relativePath - docs-relative path.
   * @param sections - section rows.
   * @returns the section.
   */
  function sectionForPath(relativePath, sections) {
    const match = /^\/([^/]+)/.exec(relativePath);
    if (match !== null) {
      const key = slugify(match[1]);
      const section = sections.find((candidate) => candidate.key === key);
      if (section !== undefined) return section;
    }
    return overviewSection(sections);
  }

  /**
   * Recover pages published in the sitemap but absent from the sidebar (category landing
   * pages, the docs home page, the versions page and a few unlisted documents).
   *
   * @param sections - section rows.
   * @param entries - catalog docs.
   * @param usedSlugs - slug dedupe set.
   * @param warnings - warning sink.
   */
  async function reconcileSitemap(sections, entries, usedSlugs, warnings) {
    const sitemapUrl = `${docsRoot}sitemap.xml`;
    const sitemapText = await readSitemapText(client, sitemapUrl);
    if (sitemapText === null) {
      warnings.push(`sitemap ${sitemapUrl}: unavailable, unlisted pages were not recovered`);
      return;
    }
    const missing = [];
    for (const url of parseSitemap(sitemapText)) {
      const relativePath = docsRelativePath(url);
      if (relativePath === null || relativePath === SEARCH_PATH) continue;
      if (usedSlugs.has(slugForPath(relativePath))) continue;
      missing.push({ url, relativePath, section: sectionForPath(relativePath, sections) });
    }
    const results = await mapLimit(missing, MAX_CONCURRENCY, async (item) => {
      try {
        const page = await fetchText(item.url);
        return { item, title: pageTitle(page.text), error: null };
      } catch (error) {
        return { item, title: '', error };
      }
    });
    for (const result of results) {
      if (result.error !== null) {
        warnings.push(`document ${result.item.url}: ${messageOf(result.error)}`);
        continue;
      }
      const relativePath = result.item.relativePath;
      pushDoc(entries, usedSlugs, result.item.section, {
        slug: uniqueSlug(slugForPath(relativePath), usedSlugs),
        title: result.title === '' ? slugForPath(relativePath) : result.title,
        group: null,
        url: sitePath(result.item.url) ?? result.item.url,
      });
    }
  }

  /**
   * Crawl the whole catalog from the live site.
   * @returns the catalog record (`builtAt`, `versions`, `sections`, `docs`, `warnings`).
   */
  async function buildCatalog() {
    const warnings = [];
    const rootPage = await fetchText(docsRoot);
    const rootItems = parseSidebar(rootPage.text);
    const versions = parseVersions(rootPage.text).map((item) => ({
      version: item.version,
      label: item.label,
      url: absoluteHref(item.url) ?? item.url,
    }));

    const sections = [];
    const sectionNodes = [];
    const usedKeys = new Set();
    for (const item of rootItems) {
      if (item.kind !== 'category' || item.href === null) continue;
      const relativePath = docsRelativePath(item.href);
      if (relativePath === null) continue;
      const key = uniqueSlug(slugify(relativePath) || slugify(item.label), usedKeys);
      usedKeys.add(key);
      const section = { key, title: item.label, order: sections.length + 1, count: 0 };
      sections.push(section);
      sectionNodes.push({ node: item, section });
    }
    if (sections.length === 0) {
      throw new Error(`no documentation sections found on ${docsRoot}`);
    }

    const pages = await crawlCategoryPages(sectionNodes, warnings);
    const entries = [];
    const usedSlugs = new Set();
    for (const { node, section } of sectionNodes) {
      const expanded = expandNode(node, 0, pages, new Set());
      collectSection(expanded, section, entries, usedSlugs);
    }

    await reconcileSitemap(sections, entries, usedSlugs, warnings);

    const sectionOrder = new Map(sections.map((section, index) => [section.key, index]));
    entries.sort((left, right) => {
      const sectionDelta = (sectionOrder.get(left.section) ?? 0) - (sectionOrder.get(right.section) ?? 0);
      if (sectionDelta !== 0) return sectionDelta;
      if (left.order !== right.order) return left.order - right.order;
      return left.slug < right.slug ? -1 : left.slug > right.slug ? 1 : 0;
    });
    for (const section of sections) {
      if (section.count === 0) {
        warnings.push(`section ${section.key}: no documents were recovered`);
      }
    }
    for (const warning of warnings) logger.warn?.(`paimon: docs ${warning}`);
    logger.info?.(`paimon: docs catalog ${version}: ${entries.length} documents in ${sections.length} sections`);
    return { builtAt: new Date().toISOString(), versions, sections, docs: entries, warnings };
  }

  // ---- index ----------------------------------------------------------------

  /**
   * Return the documentation catalog, crawling and caching it when needed.
   * @param options - `{ refresh }`; `refresh: true` bypasses the TTL.
   * @returns the Catalog.
   */
  async function index({ refresh = false } = {}) {
    const cached = await loadCachedCatalog();
    const fresh = cached !== null && Date.now() - cached.builtAtMs < ttlMs;
    if (refresh !== true && fresh) return publicCatalog(cached.record, false);
    if (catalogPromise !== null) return catalogPromise;
    catalogPromise = (async () => {
      try {
        const record = await buildCatalog();
        cachedCatalog = { builtAtMs: Date.parse(record.builtAt), record };
        await saveCachedCatalog(record);
        return publicCatalog(record, false);
      } catch (error) {
        const reason = messageOf(error);
        if (cached !== null) {
          const warning = `could not refresh the catalog from ${docsRoot}: ${reason}`;
          logger.warn?.(`paimon: ${warning}`);
          return publicCatalog(cached.record, true, [warning]);
        }
        throw codedError(`cannot read the Apache Paimon documentation from ${docsRoot}: ${reason}`, 'DOCS_OFFLINE');
      } finally {
        catalogPromise = null;
      }
    })();
    return catalogPromise;
  }

  // ---- read -----------------------------------------------------------------

  const docMemory = new Map();
  const pendingReads = new Map();

  /**
   * Absolute path of one cached document.
   * @param slug - document slug.
   * @returns the path.
   */
  function docCachePath(slug) {
    return path.join(cacheDir, `doc-${cacheVersion}`, `${slug}.json`);
  }

  /**
   * Read one cached document from disk.
   * @param slug - document slug.
   * @returns `{ builtAtMs, data }`, or `null`.
   */
  async function loadCachedDoc(slug) {
    const memory = docMemory.get(slug);
    if (memory !== undefined) return memory;
    if (cacheDir === null) return null;
    try {
      const raw = JSON.parse(await readFile(docCachePath(slug), 'utf8'));
      const builtAtMs = Date.parse(raw?.builtAt);
      if (typeof raw?.markdown !== 'string' || !Number.isFinite(builtAtMs)) return null;
      const data = {
        builtAt: raw.builtAt,
        title: typeof raw.title === 'string' ? raw.title : '',
        description: typeof raw.description === 'string' ? raw.description : '',
        markdown: raw.markdown,
      };
      const cached = { builtAtMs, data };
      docMemory.set(slug, cached);
      return cached;
    } catch (error) {
      if (error?.code !== 'ENOENT') {
        logger.warn?.(`paimon: ignoring unreadable cached document ${slug} (${messageOf(error)})`);
      }
      return null;
    }
  }

  /**
   * Persist one fetched document; cache failures only cost a refetch.
   * @param slug - document slug.
   * @param data - `{ builtAt, title, description, markdown }`.
   * @returns a promise resolved when the write finished or failed.
   */
  async function saveCachedDoc(slug, data) {
    if (cacheDir === null) return;
    try {
      await mkdir(path.join(cacheDir, `doc-${cacheVersion}`), { recursive: true });
      await writeFile(docCachePath(slug), `${JSON.stringify(data)}\n`, 'utf8');
    } catch (error) {
      logger.warn?.(`paimon: could not cache document ${slug} (${messageOf(error)})`);
    }
  }

  /**
   * Merge catalog metadata with cached/converted page data.
   * @param doc - catalog document entry.
   * @param data - `{ title, description, markdown }`.
   * @returns the Document.
   */
  function toDocument(doc, data) {
    return {
      slug: doc.slug,
      title: data.title !== '' ? data.title : doc.title,
      description: data.description,
      section: doc.section,
      group: doc.group,
      url: doc.url,
      markdown: data.markdown,
    };
  }

  /**
   * Build the `resolveLink` callback for the converter: only same-version catalog pages
   * become `doc:` links, everything else stays absolute.
   * @param catalog - the catalog whose documents are known.
   * @returns `(absoluteUrl) => string|null`.
   */
  function createLinkResolver(catalog) {
    const byPath = new Map();
    for (const doc of catalog.docs) {
      const relativePath = docsRelativePath(doc.url);
      if (relativePath !== null && !byPath.has(relativePath)) byPath.set(relativePath, doc.slug);
    }
    return (value) => {
      const relativePath = docsRelativePath(value);
      if (relativePath === null) return null;
      const slug = byPath.get(relativePath);
      return slug === undefined ? null : slug;
    };
  }

  /**
   * Absolute URL of a catalog document page.
   * @param doc - catalog document entry.
   * @returns the URL.
   */
  function documentUrl(doc) {
    if (doc.url.startsWith('http://') || doc.url.startsWith('https://')) return doc.url;
    return `${siteBase}${doc.url}`;
  }

  /**
   * Read and convert one documentation page.
   * @param slug - catalog slug.
   * @returns the Document, or `null` for an unknown slug.
   */
  async function readDocument(slug) {
    const catalog = await index();
    const doc = catalog.docs.find((candidate) => candidate.slug === slug);
    if (doc === undefined) return null;
    const cached = await loadCachedDoc(slug);
    if (cached !== null && Date.now() - cached.builtAtMs < docTtlMs) {
      return toDocument(doc, cached.data);
    }
    const pageUrl = documentUrl(doc);
    try {
      const page = await fetchText(pageUrl);
      const converted = convertDocPage(page.text, {
        pageUrl: page.url,
        resolveLink: createLinkResolver(catalog),
      });
      const data = {
        builtAt: new Date().toISOString(),
        title: cleanText(converted.title),
        description: cleanText(converted.description),
        markdown: typeof converted.markdown === 'string' ? converted.markdown : '',
      };
      docMemory.set(slug, { builtAtMs: Date.now(), data });
      await saveCachedDoc(slug, data);
      return toDocument(doc, data);
    } catch (error) {
      if (cached !== null) {
        logger.warn?.(`paimon: serving cached document ${slug} (${messageOf(error)})`);
        return toDocument(doc, cached.data);
      }
      throw codedError(`cannot read ${pageUrl}: ${messageOf(error)}`, 'DOC_UNAVAILABLE');
    }
  }

  /**
   * Read one document by slug.
   * @param slug - catalog slug.
   * @returns the Document, or `null` when the slug is not in the catalog.
   */
  function read(slug) {
    if (typeof slug !== 'string' || !SLUG_PATTERN.test(slug)) return Promise.resolve(null);
    const pending = pendingReads.get(slug);
    if (pending !== undefined) return pending;
    const promise = readDocument(slug).finally(() => pendingReads.delete(slug));
    pendingReads.set(slug, promise);
    return promise;
  }

  return { index, read };
}
