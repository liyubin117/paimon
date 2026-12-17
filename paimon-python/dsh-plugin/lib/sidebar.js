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
 * lib/sidebar.js — readers for the official Apache Paimon documentation site chrome.
 *
 * The site is Docusaurus. Three server-rendered fragments carry the structure the docs
 * source needs: the docs sidebar (`<nav aria-label="Docs sidebar">`), the docs-version
 * dropdown in the navbar, and the generated `sitemap.xml`. This module turns each of
 * them into plain data; the traversal of category pages and all HTTP work lives in
 * `lib/official.js`.
 *
 * The sidebar is parsed structurally rather than by class names only: Docusaurus renders
 * a category's children in a `<ul>` that is a *sibling* of the `<li>`'s link container,
 * so `<li>` nesting is what defines the tree.
 *
 * Public surface (see CONTRACT.md section 3.1):
 *   parseSidebar(html)  → SidebarItem[]
 *   parseVersions(html) → { version, label, url }[]
 *   parseSitemap(xml)   → string[]
 *   slugify(value)      → string
 *
 * Plain ESM, `node:` builtins only — never import `@deepseek-ai/*` or npm packages.
 */

import { attr, decodeEntities, findAll, findFirst, hasClass, parseHtml, textContent } from './html.js';

/** The docs sidebar is the only `<nav>` with this label on the page. */
const SIDEBAR_LABEL = 'Docs sidebar';
/** Class prefix of the sidebar menu list; the suffix is a build hash. */
const MENU_CLASS = 'theme-doc-sidebar-menu';
/** Class name that marks a category link (Docusaurus "sublist"). */
const SUBLIST_CLASS = 'menu__link--sublist';
/** Class prefixes of the label spans; the suffixes are build hashes. */
const CATEGORY_LABEL_PREFIX = 'categoryLinkLabel';
const DOC_LABEL_PREFIX = 'linkLabel';
/** Maximum length of a document slug. */
const SLUG_MAX_LENGTH = 64;

/**
 * Test whether an element has any class starting with a prefix.
 * @param element - element node.
 * @param prefix - class-name prefix.
 * @returns true when one class starts with the prefix.
 */
function hasClassPrefix(element, prefix) {
  const value = attr(element, 'class');
  if (value === null) return false;
  return value.split(/\s+/).some((name) => name.startsWith(prefix));
}

/**
 * Normalize label text: collapse whitespace.
 * @param value - raw text.
 * @returns the normalized text.
 */
function cleanText(value) {
  return String(value ?? '').replace(/\s+/g, ' ').trim();
}

/**
 * Find the first direct child element matching a predicate.
 * @param node - parent node.
 * @param predicate - element predicate.
 * @returns the child element, or `null`.
 */
function directChild(node, predicate) {
  if (node === null || !Array.isArray(node.children)) return null;
  for (const child of node.children) {
    if (child.type === 'element' && predicate(child)) return child;
  }
  return null;
}

/**
 * Find the item's link: a direct `<a>`, or the `<a>` inside the collapsible `<div>`.
 * The category's child list is a sibling `<ul>`, never a descendant of the link, so a
 * shallow search is enough.
 *
 * @param li - the `<li>` node.
 * @returns the link element, or `null`.
 */
function itemLink(li) {
  const direct = directChild(li, (element) => element.tag === 'a');
  if (direct !== null) return direct;
  const container = directChild(li, (element) => element.tag === 'div');
  if (container === null) return null;
  return directChild(container, (element) => element.tag === 'a');
}

/**
 * Find the item's button when a category has no link page (Docusaurus renders a
 * collapsible category as `<button class="menu__link menu__link--sublist">`).
 *
 * @param li - the `<li>` node.
 * @returns the element carrying the label, or `null`.
 */
function itemButton(li) {
  const buttonPredicate = (element) => element.tag === 'button' && hasClass(element, 'menu__link');
  const direct = directChild(li, buttonPredicate);
  if (direct !== null) return direct;
  const container = directChild(li, (element) => element.tag === 'div');
  if (container === null) return null;
  return directChild(container, buttonPredicate);
}

/**
 * Read an item's label from its `categoryLinkLabel_*`/`linkLabel_*` span, then the
 * `title` attribute, then the element text.
 *
 * @param element - the link or button element.
 * @param category - whether the item is a category.
 * @returns the label; may be an empty string.
 */
function readLabel(element, category) {
  const span = findFirst(
    element,
    (child) => child.tag === 'span'
      && hasClassPrefix(child, category ? CATEGORY_LABEL_PREFIX : DOC_LABEL_PREFIX),
  );
  if (span !== null) {
    const text = cleanText(textContent(span));
    if (text !== '') return text;
    const title = cleanText(attr(span, 'title'));
    if (title !== '') return title;
  }
  const title = cleanText(attr(element, 'title'));
  if (title !== '') return title;
  return cleanText(textContent(element));
}

/**
 * Parse one `<ul class="menu__list">` into sidebar items.
 * @param list - the `<ul>` node.
 * @returns the items in document order.
 */
function parseList(list) {
  const items = [];
  for (const child of list.children) {
    if (child.type !== 'element' || child.tag !== 'li') continue;
    const item = parseItem(child);
    if (item !== null) items.push(item);
  }
  return items;
}

/**
 * Parse one sidebar `<li>` (link container plus its optional child list).
 * @param li - the `<li>` node.
 * @returns the sidebar item, or `null` when it has no recognizable label.
 */
function parseItem(li) {
  const list = directChild(li, (element) => element.tag === 'ul');
  const children = list === null ? [] : parseList(list);
  const link = itemLink(li);
  const source = link !== null ? link : itemButton(li);
  if (source === null) return null;
  const category = hasClass(source, SUBLIST_CLASS);
  const label = readLabel(source, category);
  if (label === '') return null;
  const href = attr(source, 'href');
  return {
    label,
    href: href === null || href.trim() === '' ? null : href.trim(),
    kind: category ? 'category' : 'doc',
    children,
  };
}

/**
 * Parse the Docusaurus docs sidebar.
 *
 * SidebarItem: `{ label, href, kind: 'category'|'doc', children }`. `href` stays
 * site-absolute (`/docs/master/concepts/`); a category without a page has `href: null`.
 *
 * @param html - the rendered page HTML.
 * @returns top-level sidebar items in official order; empty when the nav is absent.
 */
export function parseSidebar(html) {
  const root = parseHtml(html);
  const nav = findFirst(
    root,
    (element) => element.tag === 'nav' && cleanText(attr(element, 'aria-label')) === SIDEBAR_LABEL,
  );
  if (nav === null) return [];
  const menu = findFirst(nav, (element) => element.tag === 'ul' && hasClass(element, MENU_CLASS))
    ?? findFirst(nav, (element) => element.tag === 'ul');
  if (menu === null) return [];
  return parseList(menu);
}

/**
 * Extract the docs version from a dropdown href such as `/docs/2.1` or an absolute
 * `https://paimon.apache.org/docs/master`.
 * @param href - the link target.
 * @returns the version, or `null` when the href is not a docs-version link.
 */
function versionFromHref(href) {
  let url;
  try {
    url = new URL(href, 'https://paimon.apache.org');
  } catch {
    return null;
  }
  const match = /^\/docs\/([^/]+)\/?$/.exec(url.pathname);
  return match === null ? null : match[1];
}

/**
 * Parse the docs-version dropdown in the site navbar (`a.dropdown__link`).
 * @param html - the rendered page HTML.
 * @returns `{ version, label, url }[]` in dropdown order, one entry per version.
 */
export function parseVersions(html) {
  const root = parseHtml(html);
  const versions = [];
  const seen = new Set();
  for (const link of findAll(root, (element) => element.tag === 'a' && hasClass(element, 'dropdown__link'))) {
    const href = attr(link, 'href');
    if (href === null) continue;
    const version = versionFromHref(href);
    if (version === null || seen.has(version)) continue;
    seen.add(version);
    const label = cleanText(textContent(link));
    versions.push({ version, label: label === '' ? version : label, url: href.trim() });
  }
  return versions;
}

/**
 * Parse every `<loc>` from a Docusaurus sitemap.
 * @param xml - the sitemap XML text.
 * @returns absolute URLs in sitemap order, deduplicated.
 */
export function parseSitemap(xml) {
  const urls = [];
  if (typeof xml !== 'string') return urls;
  const pattern = /<loc\b[^>]*>([\s\S]*?)<\/loc>/gi;
  let match = pattern.exec(xml);
  while (match !== null) {
    const value = decodeEntities(match[1]).trim();
    if (value !== '' && urls.indexOf(value) === -1) urls.push(value);
    match = pattern.exec(xml);
  }
  return urls;
}

/**
 * Turn a document path into a slug: lowercase `[a-z0-9-]`, at most 64 characters.
 * @param value - path-like text such as `/concepts/basic-concepts`.
 * @returns the slug; empty when the input has no alphanumeric character.
 */
export function slugify(value) {
  const normalized = String(value ?? '')
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '');
  if (normalized.length <= SLUG_MAX_LENGTH) return normalized;
  return normalized.slice(0, SLUG_MAX_LENGTH).replace(/-+$/, '');
}
