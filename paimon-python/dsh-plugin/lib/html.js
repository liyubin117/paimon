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
 * Minimal HTML parser and tree helpers for the Paimon docs reader.
 *
 * The bundle may import only `node:` builtins, so the docs pipeline cannot use a DOM
 * implementation. The official documentation pages are server-rendered, well-formed HTML,
 * which this parser reads into a small element/text tree; the sidebar reader and the
 * HTML-to-markdown converter both walk that tree.
 *
 * Node shape:
 *   { type: 'root', children: Node[] }
 *   { type: 'element', tag: string, attrs: { [name]: string }, children: Node[] }
 *   { type: 'text', text: string }
 */

/** Elements that never have children in HTML. */
const VOID_ELEMENTS = new Set([
  'area', 'base', 'br', 'col', 'embed', 'hr', 'img', 'input', 'link', 'meta', 'param',
  'source', 'track', 'wbr',
]);

/** Elements whose text content is not markup (never descended into). */
const RAW_TEXT_ELEMENTS = new Set(['script', 'style', 'textarea', 'title']);

/** Named character references that appear in the documentation pages. */
const NAMED_ENTITIES = Object.freeze({
  amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: '\u00a0',
  copy: '\u00a9', reg: '\u00ae', trade: '\u2122', hellip: '\u2026',
  mdash: '\u2014', ndash: '\u2013', lsquo: '\u2018', rsquo: '\u2019',
  ldquo: '\u201c', rdquo: '\u201d', laquo: '\u00ab', raquo: '\u00bb',
  times: '\u00d7', divide: '\u00f7', middot: '\u00b7', bull: '\u2022',
  dagger: '\u2020', permil: '\u2030', prime: '\u2032', Prime: '\u2033',
  larr: '\u2190', uarr: '\u2191', rarr: '\u2192', darr: '\u2193',
  harr: '\u2194', le: '\u2264', ge: '\u2265', ne: '\u2260', asymp: '\u2248',
  infin: '\u221e', sum: '\u2211', minus: '\u2212', plusmn: '\u00b1',
  frac12: '\u00bd', frac14: '\u00bc', deg: '\u00b0', micro: '\u00b5',
  alpha: '\u03b1', beta: '\u03b2', gamma: '\u03b3', delta: '\u03b4',
  epsilon: '\u03b5', theta: '\u03b8', lambda: '\u03bb', mu: '\u03bc',
  pi: '\u03c0', sigma: '\u03c3', tau: '\u03c4', phi: '\u03c6', omega: '\u03c9',
  Delta: '\u0394', Sigma: '\u03a3', Omega: '\u03a9', check: '\u2713',
  cross: '\u2717', star: '\u2606', starf: '\u2605', ensp: '\u2002', emsp: '\u2003',
  thinsp: '\u2009', zwnj: '\u200c', zwj: '\u200d', shy: '\u00ad',
});

const ENTITY_RE = /&(?:#(\d{1,7})|#[xX]([0-9a-fA-F]{1,6})|([A-Za-z][A-Za-z0-9]{1,31}));/g;

/**
 * Decode numeric and the common named character references.
 * @param value - raw text.
 * @returns decoded text; unknown references are left untouched.
 */
export function decodeEntities(value) {
  if (typeof value !== 'string' || value.indexOf('&') === -1) return value;
  return value.replace(ENTITY_RE, (whole, decimal, hex, name) => {
    if (decimal !== undefined) {
      const code = Number(decimal);
      return code > 0 && code <= 0x10ffff ? String.fromCodePoint(code) : whole;
    }
    if (hex !== undefined) {
      const code = parseInt(hex, 16);
      return code > 0 && code <= 0x10ffff ? String.fromCodePoint(code) : whole;
    }
    return Object.prototype.hasOwnProperty.call(NAMED_ENTITIES, name) ? NAMED_ENTITIES[name] : whole;
  });
}

/** Element names that implicitly close an open element of the same kind. */
const AUTO_CLOSE = Object.freeze({
  li: new Set(['li']),
  dt: new Set(['dt', 'dd']),
  dd: new Set(['dt', 'dd']),
  /* A new row closes the previous row and any cell the parser still has open. */
  tr: new Set(['tr', 'td', 'th']),
  /* A cell closes only the previous cell, never the enclosing row. */
  td: new Set(['td', 'th']),
  th: new Set(['td', 'th']),
  thead: new Set(['tr', 'td', 'th', 'thead', 'tbody', 'tfoot']),
  tbody: new Set(['tr', 'td', 'th', 'thead', 'tbody', 'tfoot']),
  tfoot: new Set(['tr', 'td', 'th', 'thead', 'tbody', 'tfoot']),
  p: new Set(['p']),
  option: new Set(['option']),
});

/** Elements that may not contain a block element; an open one is closed by such a start. */
const BLOCK_TAGS = new Set([
  'address', 'article', 'aside', 'blockquote', 'div', 'dl', 'fieldset', 'figcaption',
  'figure', 'footer', 'form', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6', 'header', 'hr', 'main',
  'nav', 'ol', 'p', 'pre', 'section', 'table', 'ul',
]);

function createRoot() {
  return { type: 'root', children: [] };
}

function createElement(tag, attrs) {
  return { type: 'element', tag, attrs, children: [] };
}

/** Add a child to the current parent, merging adjacent text nodes. */
function append(parent, node) {
  if (node.type === 'text' && node.text.length === 0) return;
  if (node.type === 'text') {
    const previous = parent.children[parent.children.length - 1];
    if (previous !== undefined && previous.type === 'text') {
      previous.text += node.text;
      return;
    }
  }
  parent.children.push(node);
}

/** Parse a start tag's attribute list. */
function parseAttributes(source) {
  const attrs = {};
  const pattern = /([^\s"'>/=]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>`]+)))?/g;
  let match = pattern.exec(source);
  while (match !== null) {
    const name = match[1].toLowerCase();
    let value = match[2] !== undefined ? match[2] : match[3] !== undefined ? match[3] : match[4];
    if (value === undefined) value = '';
    attrs[name] = decodeEntities(value);
    match = pattern.exec(source);
  }
  return attrs;
}

/**
 * Parse one HTML document (or fragment) into a node tree.
 * Tolerant by design: unknown end tags are ignored, unclosed elements are closed at the end,
 * comments/doctypes are dropped, and script/style bodies are skipped.
 *
 * @param html - the HTML text.
 * @returns the root node.
 */
export function parseHtml(html) {
  const root = createRoot();
  const stack = [root];
  const source = typeof html === 'string' ? html : '';
  const current = () => stack[stack.length - 1];
  let index = 0;

  const pushText = (text) => {
    append(current(), { type: 'text', text: decodeEntities(text) });
  };
  const closeTo = (tag) => {
    for (let position = stack.length - 1; position > 0; position -= 1) {
      if (stack[position].type === 'element' && stack[position].tag === tag) {
        stack.length = position;
        return true;
      }
    }
    return false;
  };
  const openElement = (tag, attrs) => {
    if (AUTO_CLOSE[tag] !== undefined) {
      const top = current();
      if (top.type === 'element' && AUTO_CLOSE[tag].has(top.tag)) stack.pop();
    }
    if (BLOCK_TAGS.has(tag)) {
      const top = current();
      if (top.type === 'element' && top.tag === 'p') stack.pop();
    }
    const node = createElement(tag, attrs);
    append(current(), node);
    return node;
  };

  while (index < source.length) {
    const lt = source.indexOf('<', index);
    if (lt === -1) {
      pushText(source.slice(index));
      break;
    }
    if (lt > index) pushText(source.slice(index, lt));

    if (source.startsWith('<!--', lt)) {
      const end = source.indexOf('-->', lt + 4);
      index = end === -1 ? source.length : end + 3;
      continue;
    }
    if (source.startsWith('<![CDATA[', lt)) {
      const end = source.indexOf(']]>', lt + 9);
      pushText(source.slice(lt + 9, end === -1 ? source.length : end));
      index = end === -1 ? source.length : end + 3;
      continue;
    }
    if (source.startsWith('<!', lt) || source.startsWith('<?', lt)) {
      const end = source.indexOf('>', lt + 2);
      index = end === -1 ? source.length : end + 1;
      continue;
    }

    const next = source.charAt(lt + 1);
    if (next === '/') {
      const end = source.indexOf('>', lt + 2);
      if (end === -1) {
        pushText(source.slice(lt));
        break;
      }
      const tag = source.slice(lt + 2, end).trim().toLowerCase();
      if (tag.length > 0) closeTo(tag);
      index = end + 1;
      continue;
    }

    // Start tag: read the name, then scan attributes honouring quoted values.
    const nameMatch = /^<([A-Za-z][A-Za-z0-9:_-]*)/.exec(source.slice(lt, lt + 64));
    if (nameMatch === null) {
      pushText('<');
      index = lt + 1;
      continue;
    }
    const tag = nameMatch[1].toLowerCase();
    let cursor = lt + nameMatch[0].length;
    let quote = null;
    while (cursor < source.length) {
      const character = source.charAt(cursor);
      if (quote !== null) {
        if (character === quote) quote = null;
      } else if (character === '"' || character === "'") {
        // Only treat a quote as an attribute value delimiter; quote characters inside
        // attribute values are always preceded by '=' in the pages we read.
        quote = character;
      } else if (character === '>') {
        break;
      }
      cursor += 1;
    }
    const rawAttrs = source.slice(lt + nameMatch[0].length, cursor);
    const selfClosing = rawAttrs.trimEnd().endsWith('/');
    const node = openElement(tag, parseAttributes(rawAttrs));
    index = cursor + 1;

    if (VOID_ELEMENTS.has(tag) || selfClosing) continue;
    if (RAW_TEXT_ELEMENTS.has(tag)) {
      const close = source.toLowerCase().indexOf(`</${tag}`, index);
      const end = close === -1 ? source.length : close;
      node.raw = decodeEntities(source.slice(index, end));
      if (tag !== 'script' && tag !== 'style') append(node, { type: 'text', text: node.raw });
      if (close === -1) {
        index = source.length;
      } else {
        const gt = source.indexOf('>', close);
        index = gt === -1 ? source.length : gt + 1;
      }
      continue;
    }
    stack.push(node);
  }

  return root;
}

/**
 * Visit every element node depth-first.
 * @param node - start node.
 * @param visit - callback; return `false` to skip that node's children.
 */
export function walk(node, visit) {
  if (node === null || typeof node !== 'object') return;
  if (node.type === 'element' && visit(node) === false) return;
  if (!Array.isArray(node.children)) return;
  for (const child of node.children) walk(child, visit);
}

/**
 * Collect elements matching a predicate, in document order.
 * @param node - start node.
 * @param predicate - element predicate.
 * @returns matching elements.
 */
export function findAll(node, predicate) {
  const found = [];
  walk(node, (element) => {
    if (predicate(element)) found.push(element);
  });
  return found;
}

/**
 * Find the first matching element, in document order.
 * @param node - start node.
 * @param predicate - element predicate.
 * @returns the element, or `null`.
 */
export function findFirst(node, predicate) {
  let found = null;
  walk(node, (element) => {
    if (found !== null) return false;
    if (predicate(element)) {
      found = element;
      return false;
    }
    return true;
  });
  return found;
}

/**
 * Read one attribute.
 * @param element - element node.
 * @param name - lowercase attribute name.
 * @returns the value, or `null`.
 */
export function attr(element, name) {
  if (element === null || element.type !== 'element') return null;
  const value = element.attrs[name];
  return value === undefined ? null : value;
}

/**
 * Test one class name.
 * @param element - element node.
 * @param name - class name to look for.
 * @returns true when the class list contains the name.
 */
export function hasClass(element, name) {
  const value = attr(element, 'class');
  if (value === null) return false;
  return value.split(/\s+/).indexOf(name) !== -1;
}

/**
 * Concatenate an element's text.
 * `<br>` becomes a newline; optionally `<blockquote>`/block elements do not.
 *
 * @param node - start node.
 * @param options - `{ br: string }` replacement for line breaks (default `\n`).
 * @returns the text content.
 */
export function textContent(node, options = {}) {
  const lineBreak = typeof options.br === 'string' ? options.br : '\n';
  const parts = [];
  const collect = (current) => {
    if (current === null || typeof current !== 'object') return;
    if (current.type === 'text') {
      parts.push(current.text);
      return;
    }
    if (current.type === 'element') {
      if (current.tag === 'br') {
        parts.push(lineBreak);
        return;
      }
      if (current.tag === 'script' || current.tag === 'style') return;
    }
    for (const child of current.children || []) collect(child);
  };
  collect(node);
  return parts.join('');
}

/**
 * Normalize a URL against a base, dropping any fragment.
 * @param value - relative or absolute URL.
 * @param baseUrl - absolute base URL.
 * @returns the absolute URL without a fragment, or `null` when it is not resolvable.
 */
export function absoluteUrl(value, baseUrl) {
  if (typeof value !== 'string' || value.trim().length === 0) return null;
  try {
    const url = new URL(value.trim(), baseUrl);
    url.hash = '';
    return url.href;
  } catch {
    return null;
  }
}
