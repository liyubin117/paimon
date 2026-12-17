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
 * One live Apache Paimon documentation page (Docusaurus v3 server-rendered HTML) to the
 * GitHub-flavoured markdown the plugin's docs reader renders.
 *
 * The reader never injects HTML: it parses markdown into React elements itself. This module is
 * therefore the trust boundary between the official site and that renderer — it extracts the
 * article, converts it to the subset of markdown the renderer understands, and guarantees that
 * no raw HTML/JSX survives outside fenced code.
 *
 * The parsing helpers come from `lib/html.js` (the bundle may not import a DOM implementation).
 *
 * @module lib/html-to-markdown
 */

import { absoluteUrl, attr, findFirst, parseHtml, textContent } from './html.js';

/** Elements that never contribute content (page chrome, controls, scripts, icons). */
const DROPPED_TAGS = new Set([
  'area', 'base', 'button', 'canvas', 'col', 'colgroup', 'embed', 'form', 'head', 'iframe',
  'input', 'link', 'map', 'meta', 'nav', 'noscript', 'object', 'param', 'path', 'script',
  'select', 'source', 'style', 'svg', 'template', 'textarea', 'title', 'track', 'use', 'video',
  'audio',
]);

/**
 * Class tokens that mark documentation chrome or copy controls. Docusaurus appends a hash to
 * many module class names (for example `tocCollapsible_ETCw`), so matching is by token/prefix.
 */
const DROPPED_CLASS_TOKENS = new Set([
  'admonition-icon', 'hash-link', 'pagination-nav', 'table-of-contents', 'theme-doc-breadcrumbs',
  'theme-doc-footer', 'theme-doc-toc', 'theme-doc-toc-desktop', 'theme-doc-toc-mobile',
  'theme-edit-this-page',
]);

const DROPPED_CLASS_PREFIXES = [
  'admonitionIcon', 'breadcrumbs', 'codeBlockTitle', 'copyButton', 'noPrint', 'tocCollapsible',
  'tableOfContents', 'theme-doc-breadcrumbs', 'theme-doc-footer', 'theme-doc-toc',
  'theme-edit-this-page',
];

/** Tags rendered as blocks; every other element is treated as inline content. */
const BLOCK_TAGS = new Set([
  'address', 'article', 'aside', 'blockquote', 'body', 'center', 'dd', 'details', 'dialog',
  'div', 'dl', 'dt', 'fieldset', 'figcaption', 'figure', 'footer', 'form', 'h1', 'h2', 'h3',
  'h4', 'h5', 'h6', 'header', 'hgroup', 'hr', 'html', 'li', 'main', 'nav', 'ol', 'p', 'pre',
  'section', 'summary', 'table', 'tbody', 'td', 'tfoot', 'th', 'thead', 'tr', 'ul',
]);

/** Admonition type suffixes that Docusaurus emits as `theme-admonition-<type>`. */
const ADMONITION_TYPES = new Set(['note', 'tip', 'info', 'caution', 'warning', 'danger']);

/** Whitespace and zero-width characters that the SSR markup leaves in text nodes. */
const ZERO_WIDTH_RE = /[\u200b-\u200d\ufeff]/g;

/** Recursion cap; real documentation nests a handful of levels, malformed markup must not hang. */
const MAX_DEPTH = 32;

/**
 * Read the class list of an element.
 * @param element - element node.
 * @returns its class tokens, in source order.
 */
function classTokens(element) {
  const value = attr(element, 'class');
  if (value === null) return [];
  return value.split(/\s+/).filter((token) => token.length > 0);
}

/**
 * Test one whole class token.
 * @param element - element node.
 * @param name - exact class name.
 * @returns true when the class list contains it.
 */
function hasToken(element, name) {
  return classTokens(element).indexOf(name) !== -1;
}

/**
 * Test whether any class token starts with a prefix (Docusaurus hashes class names).
 * @param element - element node.
 * @param prefix - class-name prefix.
 * @returns true for a match.
 */
function hasTokenPrefix(element, prefix) {
  return classTokens(element).some((token) => token.startsWith(prefix));
}

/** Collapse all whitespace runs to single spaces. */
function collapse(value) {
  return String(value).replace(/\s+/g, ' ');
}

/** Strip zero-width characters that SSR anchors leave in text. */
function stripZeroWidth(value) {
  return String(value).replace(ZERO_WIDTH_RE, '');
}

/**
 * Plain text of a node with whitespace collapsed and zero-width characters removed.
 * @param node - node to read.
 * @returns the normalized text.
 */
function plainText(node) {
  return collapse(stripZeroWidth(textContent(node))).trim();
}

/**
 * Depth for descending one level into the tree.
 * @param context - conversion context.
 * @returns a copy with the depth increased.
 */
function deeper(context) {
  return { ...context, depth: context.depth + 1 };
}

/**
 * Test whether an element is documentation chrome and must not be rendered.
 * @param element - element node.
 * @returns true when the element (and its subtree) is dropped.
 */
function isDroppedElement(element) {
  if (DROPPED_TAGS.has(element.tag)) return true;
  if (attr(element, 'aria-hidden') === 'true') return true;
  for (const token of classTokens(element)) {
    if (DROPPED_CLASS_TOKENS.has(token)) return true;
    if (DROPPED_CLASS_PREFIXES.some((prefix) => token.startsWith(prefix))) return true;
  }
  return false;
}

/**
 * Collect the outermost element matches, in document order.
 * @param node - start node; its own tag is not tested.
 * @param predicate - element predicate.
 * @returns matching elements; matched subtrees are not descended into.
 */
function collectTopElements(node, predicate) {
  const found = [];
  const visit = (current) => {
    for (const child of current.children || []) {
      if (child.type !== 'element') continue;
      if (predicate(child)) {
        found.push(child);
        continue;
      }
      visit(child);
    }
  };
  visit(node);
  return found;
}

/**
 * Find the article that carries the documentation content.
 * @param root - parsed document.
 * @returns the `theme-doc-markdown` element, else the article, else the page root.
 */
function findDocContainer(root) {
  return (
    findFirst(root, (element) => hasToken(element, 'theme-doc-markdown')) ||
    findFirst(root, (element) => element.tag === 'article') ||
    findFirst(root, (element) => element.tag === 'main') ||
    root
  );
}

/**
 * Extract the document title.
 * @param container - article element.
 * @param root - parsed document.
 * @returns `{ title, element }`; `element` is the h1 that supplied the title, or null.
 */
function extractTitle(container, root) {
  const heading = findFirst(container, (element) => element.tag === 'h1');
  if (heading !== null) {
    const title = plainText(heading);
    if (title.length > 0) return { title, element: heading };
  }
  const titleElement = findFirst(root, (element) => element.tag === 'title');
  if (titleElement === null) return { title: '', element: null };
  const raw = plainText(titleElement);
  const title = raw.replace(/\s*[|\u2013\u2014-]\s*Apache Paimon\s*$/i, '').trim();
  return { title: title.length > 0 ? title : raw, element: null };
}

/**
 * Extract the meta description, dropping markup the SSR page can leave in it.
 *
 * Docusaurus falls back to the leading content of the page when the docs source declares no
 * description; the Paimon sources start with an HTML comment, so the meta content is the
 * worthless string `<!--`. Comments and tags are stripped and an empty result is returned.
 *
 * @param root - parsed document.
 * @returns the cleaned description, or an empty string.
 */
function extractDescription(root) {
  const meta = findFirst(
    root,
    (element) => element.tag === 'meta' && String(attr(element, 'name')).toLowerCase() === 'description',
  );
  if (meta === null) return '';
  const content = attr(meta, 'content');
  if (content === null) return '';
  const cleaned = content
    .replace(/<!--[\s\S]*?-->/g, ' ')
    .replace(/<!--[\s\S]*$/, ' ')
    .replace(/<[^>]*>/g, ' ');
  return collapse(cleaned).trim();
}

/**
 * Normalize a page URL used as the base for relative hrefs.
 *
 * Docusaurus documents are canonical without a trailing slash (`og:url` form) and relative
 * links such as `../maintenance/configurations` assume that base; the site redirects the
 * no-slash URL to a slash form for delivery, so a caller that keeps the redirect URL as the
 * page URL would resolve relative links one directory too deep. Strip the trailing slash from
 * the path to make resolution deterministic.
 *
 * @param value - candidate page URL.
 * @returns the normalized absolute URL, or null when absent/invalid.
 */
function normalizePageUrl(value) {
  if (typeof value !== 'string' || value.trim().length === 0) return null;
  try {
    const url = new URL(value.trim());
    if (url.pathname.length > 1) url.pathname = url.pathname.replace(/\/+$/, '');
    return url.href;
  } catch {
    return null;
  }
}

/**
 * Absolute URL for an href, with the fragment removed.
 * @param value - raw href.
 * @param pageUrl - normalized page URL, or null.
 * @returns the absolute URL, or null when it cannot be made absolute.
 */
function absoluteWithoutFragment(value, pageUrl) {
  if (pageUrl !== null) return absoluteUrl(value, pageUrl);
  if (/^[a-z][a-z0-9+.-]*:/i.test(value)) {
    try {
      const url = new URL(value);
      url.hash = '';
      return url.href;
    } catch {
      return null;
    }
  }
  return null;
}

/**
 * Escape plain prose so the reader's inline tokenizer shows it literally.
 * @param value - decoded text.
 * @param context - conversion context (`inCell` escapes table separators, `inLabel` strips
 *   square brackets because the renderer's link-label pattern cannot contain them).
 * @returns the escaped text.
 */
function escapeProse(value, context) {
  const collapsed = collapse(stripZeroWidth(value));
  if (collapsed.length === 0) return '';
  // A whitespace-only node separates two inline elements; keep one space so words and links
  // do not run together. The paragraph-level collapse trims it at the edges.
  if (collapsed.trim().length === 0) return ' ';
  let text = collapsed;
  if (context.inLabel) text = text.replace(/[[\]]/g, ' ');
  text = text.replace(/\\/g, '\\\\');
  text = text.replace(/([`*[\]<>])/g, '\\$1');
  text = text.replace(/~~/g, '\\~\\~');
  if (context.inCell) text = text.replace(/\|/g, '\\|');
  return text;
}

/**
 * Collapse whitespace outside inline code spans and trim the result.
 * @param value - assembled inline markdown.
 * @returns the normalized markdown.
 */
function collapseInlineSpaces(value) {
  let out = '';
  let inCode = false;
  let codeRun = 0;
  let index = 0;
  while (index < value.length) {
    const character = value.charAt(index);
    if (character === '\\') {
      const next = value.charAt(index + 1);
      if (next.length > 0) {
        out += character + next;
        index += 2;
        continue;
      }
    }
    if (character === '`') {
      let run = 1;
      while (value.charAt(index + run) === '`') run += 1;
      out += value.slice(index, index + run);
      if (!inCode) {
        inCode = true;
        codeRun = run;
      } else if (run === codeRun) {
        inCode = false;
      }
      index += run;
      continue;
    }
    if (!inCode && /\s/.test(character)) {
      while (index < value.length && /\s/.test(value.charAt(index))) index += 1;
      const previous = out.charAt(out.length - 1);
      const next = value.charAt(index);
      if (previous.length > 0 && previous !== ' ' && next.length > 0) out += ' ';
      continue;
    }
    out += character;
    index += 1;
  }
  return out.trim();
}

/**
 * Render inline code with a backtick fence that cannot be closed by the content.
 * @param value - code text.
 * @returns the markdown code span, or an empty string.
 */
function codeSpan(value) {
  const text = collapse(stripZeroWidth(value)).trim();
  if (text.length === 0) return '';
  const runs = text.match(/`+/g) || [];
  const longest = runs.reduce((longestRun, run) => Math.max(longestRun, run.length), 0);
  const fence = '`'.repeat(longest + 1);
  const padding =
    text.startsWith('`') || text.endsWith('`') || text.startsWith(' ') || text.endsWith(' ')
      ? ' '
      : '';
  return fence + padding + text + padding + fence;
}

/**
 * Render an image as an italic caption; the reader has no image pane.
 * @param element - img element.
 * @returns the caption markdown.
 */
function imageCaption(element) {
  const rawAlt = stripZeroWidth(attr(element, 'alt') || '');
  const alt = collapse(rawAlt.replace(/[`*_[\]<>~|]/g, ' ')).trim();
  return alt.length > 0 ? `*[image: ${alt}]*` : '*[image]*';
}

/**
 * Encode a URL for use as a markdown link target.
 * @param value - absolute URL.
 * @returns the same URL with characters the renderer cannot parse escaped.
 */
function safeLinkTarget(value) {
  return String(value)
    .replace(/ /g, '%20')
    .replace(/\(/g, '%28')
    .replace(/\)/g, '%29')
    .replace(/</g, '%3C')
    .replace(/>/g, '%3E');
}

/**
 * Render one anchor as a markdown link.
 *
 * Same-page `#id` links are kept as anchors; every other href is resolved against the page URL
 * and either mapped to `doc:<slug>` by the caller's resolver, kept as an absolute http(s) URL,
 * or reduced to its text when it cannot be made absolute (never emit relative links).
 *
 * @param element - anchor element.
 * @param context - conversion context.
 * @returns the link markdown, or just the label when no usable target exists.
 */
function renderLink(element, context) {
  const label = renderInline(element.children || [], { ...context, inLabel: true, depth: context.depth + 1 });
  if (label.length === 0) return '';
  if (context.inLabel) return label;
  const raw = attr(element, 'href');
  if (raw === null) return label;
  const href = raw.trim();
  if (href.length === 0) return label;
  if (/^(?:javascript|data|vbscript):/i.test(href)) return label;
  if (href.startsWith('#')) return `[${label}](${href})`;
  if (/^mailto:/i.test(href)) return `[${label}](${safeLinkTarget(href)})`;

  const hashIndex = href.indexOf('#');
  const fragment = hashIndex === -1 ? '' : href.slice(hashIndex);
  const absolute = absoluteWithoutFragment(hashIndex === -1 ? href : href.slice(0, hashIndex), context.pageUrl);

  if (absolute !== null && context.resolveLink !== null) {
    let slug = null;
    try {
      slug = context.resolveLink(absolute);
    } catch {
      slug = null;
    }
    if (typeof slug === 'string' && slug.trim().length > 0) {
      return `[${label}](doc:${slug.trim().replace(/\s+/g, '-')}${fragment})`;
    }
  }
  if (absolute === null) return label;
  if (/^https?:\/\//i.test(absolute)) {
    return `[${label}](${safeLinkTarget(absolute)}${safeLinkTarget(fragment)})`;
  }
  if (/^[a-z][a-z0-9+.-]*:/i.test(absolute)) return `[${label}](${safeLinkTarget(absolute)})`;
  return label;
}

/**
 * Wrap inline children in an emphasis marker unless they render empty.
 *
 * The reader's emphasis patterns cannot parse one emphasis marker inside another (a single `*`
 * inside `**` closes the bold run early), so nested emphasis is flattened to its text.
 *
 * @param marker - markdown marker, for example `**`.
 * @param element - element whose children are wrapped.
 * @param context - conversion context.
 * @returns the wrapped markdown.
 */
function wrapInline(marker, element, context) {
  const inner = renderInline(element.children || [], { ...deeper(context), inEmphasis: true });
  if (inner.trim().length === 0) return '';
  if (context.inEmphasis) return inner;
  return marker + inner + marker;
}

/**
 * Flatten a list that appears inside inline content (table cells, prose runs).
 * @param element - ul/ol element.
 * @param context - conversion context.
 * @returns one space-joined string of the item texts.
 */
function inlineList(element, context) {
  const items = (element.children || []).filter(
    (child) => child.type === 'element' && child.tag === 'li',
  );
  const parts = items
    .map((item) => renderInline(item.children || [], deeper(context)).trim())
    .filter((part) => part.length > 0);
  return parts.join(' ');
}

/**
 * Render one inline element.
 * @param element - element node.
 * @param context - conversion context.
 * @returns the inline markdown.
 */
function renderInlineElement(element, context) {
  if (context.depth > MAX_DEPTH) return escapeProse(textContent(element), context);
  switch (element.tag) {
    case 'br':
      return ' ';
    case 'code':
    case 'kbd':
      return codeSpan(textContent(element));
    case 'strong':
    case 'b':
      return wrapInline('**', element, context);
    case 'em':
    case 'i':
      return wrapInline('*', element, context);
    case 'del':
    case 's':
      return wrapInline('~~', element, context);
    case 'sub':
    case 'sup':
    case 'span':
    case 'small':
    case 'mark':
    case 'u':
    case 'q':
      return renderInline(element.children || [], deeper(context));
    case 'a':
      return renderLink(element, context);
    case 'img':
      return imageCaption(element);
    case 'pre':
      return escapeProse(textContent(element, { br: ' ' }), context);
    case 'ul':
    case 'ol':
      return inlineList(element, context);
    case 'li':
      return renderInline(element.children || [], deeper(context));
    case 'dt':
      return `**${renderInline(element.children || [], deeper(context))}**`;
    case 'table':
      return inlineTable(element, context);
    default:
      if (BLOCK_TAGS.has(element.tag)) {
        return `${renderInline(element.children || [], deeper(context))} `;
      }
      return renderInline(element.children || [], deeper(context));
  }
}

/**
 * Render one inline node.
 * @param node - node to render.
 * @param context - conversion context.
 * @returns the inline markdown.
 */
function renderInlineNode(node, context) {
  if (node.type === 'text') return escapeProse(node.text, context);
  if (node.type !== 'element') return '';
  if (isDroppedElement(node)) return '';
  return renderInlineElement(node, context);
}

/**
 * Render a run of inline nodes to one markdown string.
 * @param nodes - nodes to render.
 * @param context - conversion context.
 * @returns the inline markdown with whitespace collapsed.
 */
function renderInline(nodes, context) {
  if (context.depth > MAX_DEPTH) {
    const text = collapse(stripZeroWidth(nodes.map((node) => textContent(node)).join(''))).trim();
    return escapeProse(text, context);
  }
  const pieces = [];
  for (const node of nodes) {
    const piece = renderInlineNode(node, context);
    if (piece.length > 0) pieces.push(piece);
  }
  return collapseInlineSpaces(pieces.join(''));
}

/**
 * Escape a leading character sequence that would start a markdown block.
 * @param text - paragraph text.
 * @returns text with the leading marker escaped when needed.
 */
function escapeLeadingMarker(text) {
  if (text.length === 0) return text;
  if (/^[#>]/.test(text)) return `\\${text}`;
  if (/^[-+]\s/.test(text)) return `\\${text}`;
  if (/^\d{1,9}[.)]\s/.test(text)) return text.replace(/^(\d{1,9})([.)])/, '$1\\$2');
  if (/^(?:-{3,}|\*{3,}|_{3,})\s*$/.test(text)) return `\\${text}`;
  return text;
}

/**
 * Render a paragraph from an inline run.
 * @param nodes - inline nodes.
 * @param context - conversion context.
 * @returns one paragraph block, or an empty array.
 */
function paragraphBlock(nodes, context) {
  const text = escapeLeadingMarker(renderInline(nodes, context));
  if (text.length === 0) return [];
  return [{ type: 'paragraph', text }];
}

/**
 * Render an h1..h6 element.
 * @param element - heading element; already stripped of its `hash-link` child by the walker.
 * @param context - conversion context.
 * @returns zero or one heading block.
 */
function headingBlock(element, context) {
  const level = Math.min(6, Math.max(1, Number(element.tag.slice(1)) || 1));
  const text = renderInline(element.children || [], deeper(context));
  if (text.length === 0) return [];
  return [{ type: 'heading', level, text }];
}

/**
 * Test whether a div wraps a Prism code block.
 * @param element - div element.
 * @returns true for a code-block container.
 */
function isCodeContainer(element) {
  const tokens = classTokens(element);
  if (tokens.some((token) => token.startsWith('codeBlockContainer') || token === 'theme-code-block')) {
    return true;
  }
  if (tokens.some((token) => /^language-[a-z0-9+#._-]+$/i.test(token))) {
    return findFirst(element, (child) => child.tag === 'pre') !== null;
  }
  return false;
}

/**
 * Reconstruct the text of a code block.
 *
 * Prism emits one `div.token-line` per source line, with spans for tokens and a trailing
 * `<br>`; textContent with `<br>` mapped to a newline reproduces the source exactly.
 *
 * @param pre - pre element.
 * @returns the code text without a trailing newline.
 */
function codeText(pre) {
  const tokenLines = collectTopElements(pre, (element) => hasToken(element, 'token-line'));
  const raw =
    tokenLines.length > 0
      ? tokenLines.map((line) => textContent(line, { br: '' })).join('\n')
      : textContent(pre, { br: '\n' });
  return raw.replace(/^(?:\r?\n)+/, '').replace(/(?:\r?\n)+$/, '');
}

/**
 * Read the language info string of a code block.
 * @param container - code-block container or pre element.
 * @param pre - pre element.
 * @returns the language, or an empty string when the block declares none.
 */
function codeLanguage(container, pre) {
  const candidates = [pre, container, findFirst(pre, (element) => element.tag === 'code')];
  for (const candidate of candidates) {
    if (candidate === null) continue;
    for (const token of classTokens(candidate)) {
      const match = /^language-([A-Za-z0-9_+#.-]+)$/.exec(token);
      if (match !== null) return match[1];
    }
  }
  return '';
}

/**
 * Fence marker long enough that the code content cannot close it early.
 * @param code - code text.
 * @returns the backtick run.
 */
function codeFence(code) {
  const runs = code.match(/`+/g) || [];
  const longest = runs.reduce((longestRun, run) => Math.max(longestRun, run.length), 0);
  return '`'.repeat(Math.max(3, longest + 1));
}

/**
 * Render a code block.
 * @param element - pre element or code-block container.
 * @returns zero or one code block.
 */
function codeBlock(element) {
  const pre = element.tag === 'pre' ? element : findFirst(element, (child) => child.tag === 'pre');
  if (pre === null) return [];
  return [{ type: 'code', lang: codeLanguage(element, pre), code: codeText(pre) }];
}

/**
 * Render a ul/ol element.
 * @param element - list element.
 * @param context - conversion context.
 * @returns one list block.
 */
function listBlock(element, context) {
  const ordered = element.tag === 'ol';
  const declaredStart = Number.parseInt(attr(element, 'start') || '', 10);
  const start = ordered && Number.isFinite(declaredStart) && declaredStart >= 0 ? declaredStart : 1;
  const items = (element.children || [])
    .filter((child) => child.type === 'element' && child.tag === 'li')
    .map((item) => ({ blocks: itemBlocks(item, context) }));
  return { type: 'list', ordered, start, items };
}

/**
 * Convert one list item.
 * @param element - li element.
 * @param context - conversion context.
 * @returns the item's blocks, with a task-list marker prefixed to its first paragraph.
 */
function itemBlocks(element, context) {
  const blocks = renderBlocks(element.children || [], deeper(context));
  const checkbox = findFirst(
    element,
    (child) => child.tag === 'input' && String(attr(child, 'type')).toLowerCase() === 'checkbox',
  );
  if (checkbox !== null) {
    const marker = attr(checkbox, 'checked') === null ? '[ ]' : '[x]';
    if (blocks.length > 0 && blocks[0].type === 'paragraph') {
      blocks[0] = { type: 'paragraph', text: `${marker} ${blocks[0].text}` };
    } else {
      blocks.unshift({ type: 'paragraph', text: marker });
    }
  }
  return blocks;
}

/**
 * Collect the rows of a table, split into header and body sections, skipping nested tables.
 * @param table - table element.
 * @returns `{ head, body }` arrays of rows, each row an array of th/td elements.
 */
function collectTableRows(table) {
  const head = [];
  const body = [];
  const visit = (node, target) => {
    for (const child of node.children || []) {
      if (child.type !== 'element') continue;
      if (child.tag === 'table') continue;
      if (child.tag === 'thead') {
        visit(child, head);
        continue;
      }
      if (child.tag === 'tbody' || child.tag === 'tfoot') {
        visit(child, body);
        continue;
      }
      if (child.tag === 'tr') {
        const cells = rowCells(child);
        if (cells.length > 0) target.push(cells);
        continue;
      }
      visit(child, target);
    }
  };
  visit(table, body);
  return { head, body };
}

/**
 * Read the th/td cells of one row.
 * @param row - tr element.
 * @returns the cell elements.
 */
function rowCells(row) {
  return (row.children || []).filter(
    (child) => child.type === 'element' && (child.tag === 'td' || child.tag === 'th'),
  );
}

/**
 * Read the alignment of a table cell.
 * @param cell - th/td element.
 * @returns `left`, `center`, `right`, or null.
 */
function cellAlignment(cell) {
  const declared = String(attr(cell, 'align') || '').toLowerCase();
  if (declared === 'left' || declared === 'center' || declared === 'right') return declared;
  const style = attr(cell, 'style') || '';
  const match = /text-align\s*:\s*(left|center|right)/i.exec(style);
  return match === null ? null : match[1].toLowerCase();
}

/**
 * Flatten one table cell into a single markdown line.
 * @param cell - th/td element.
 * @param context - conversion context.
 * @returns the escaped cell text.
 */
function cellText(cell, context) {
  return renderInline(cell.children || [], { ...deeper(context), inCell: true });
}

/**
 * Render a table as a GFM table.
 * @param element - table element.
 * @param context - conversion context.
 * @returns zero or one table block.
 */
function tableBlock(element, context) {
  const { head, body } = collectTableRows(element);
  let headerCells = null;
  let bodyRows = body;
  if (head.length > 0) {
    headerCells = head[head.length - 1];
    bodyRows = head.slice(0, -1).concat(body);
  } else if (body.length > 0 && body[0].some((cell) => cell.tag === 'th')) {
    headerCells = body[0];
    bodyRows = body.slice(1);
  }
  bodyRows = bodyRows.filter((cells) => cells.length > 0);
  let columnCount = headerCells === null ? 0 : headerCells.length;
  for (const cells of bodyRows) columnCount = Math.max(columnCount, cells.length);
  if (columnCount === 0) return [];
  const header = [];
  const aligns = [];
  for (let index = 0; index < columnCount; index += 1) {
    const cell = headerCells !== null && index < headerCells.length ? headerCells[index] : null;
    header.push(cell === null ? '' : cellText(cell, context));
    aligns.push(cell === null ? null : cellAlignment(cell));
  }
  const rows = bodyRows.map((cells) => {
    const out = [];
    for (let index = 0; index < columnCount; index += 1) {
      out.push(index < cells.length ? cellText(cells[index], context) : '');
    }
    return out;
  });
  return [{ type: 'table', header, rows, aligns }];
}

/**
 * Flatten a table that appears inside inline content (an unknown wrapper, a table cell).
 * @param element - table element.
 * @param context - conversion context.
 * @returns the rows as one plain-text string.
 */
function inlineTable(element, context) {
  const blocks = tableBlock(element, context);
  if (blocks.length === 0) return escapeProse(textContent(element), context);
  const table = blocks[0];
  const rows = [table.header, ...table.rows]
    .map((cells) => cells.filter((cell) => cell.length > 0).join(' | '))
    .filter((row) => row.length > 0);
  const text = rows.join('; ');
  return context.inCell ? text.replace(/\|/g, '\\|') : text;
}

/**
 * Render a Docusaurus admonition as a blockquote.
 * @param element - admonition container.
 * @param context - conversion context.
 * @returns zero or one quote block.
 */
function admonitionBlock(element, context) {
  let type = 'note';
  for (const token of classTokens(element)) {
    const match = /^theme-admonition-([a-z]+)$/.exec(token);
    if (match !== null && ADMONITION_TYPES.has(match[1])) {
      type = match[1];
      break;
    }
  }
  const headingElement = findFirst(element, (child) => hasTokenPrefix(child, 'admonitionHeading'));
  const contentElement = findFirst(element, (child) => hasTokenPrefix(child, 'admonitionContent'));
  const declaredHeading =
    headingElement === null ? '' : renderInline(headingElement.children || [], deeper(context));
  const heading =
    declaredHeading.length > 0 ? declaredHeading : type.charAt(0).toUpperCase() + type.slice(1);
  const contentBlocks =
    contentElement !== null
      ? renderBlocks(contentElement.children || [], deeper(context))
      : renderBlocks(
          (element.children || []).filter(
            (child) => child !== headingElement && child !== contentElement,
          ),
          deeper(context),
        );
  return [{ type: 'quote', blocks: [{ type: 'paragraph', text: `**${heading}**` }, ...contentBlocks] }];
}

/**
 * Render a `<Tabs>` container as sequential labelled panels.
 * @param element - tabs container.
 * @param context - conversion context.
 * @returns the rendered blocks.
 */
function tabsBlocks(element, context) {
  const labels = collectTopElements(element, (child) => attr(child, 'role') === 'tab');
  let panels = collectTopElements(element, (child) => attr(child, 'role') === 'tabpanel');
  if (panels.length === 0) {
    // Older Docusaurus output marks the panels with `tabItem_*` but no role; the tab labels
    // carry the same class and are told apart by their `role="tab"` attribute.
    panels = collectTopElements(
      element,
      (child) => hasTokenPrefix(child, 'tabItem') && attr(child, 'role') === null,
    );
  }
  if (panels.length === 0) return renderBlocks(element.children || [], deeper(context));
  const blocks = [];
  panels.forEach((panel, index) => {
    const label = index < labels.length ? renderInline(labels[index].children || [], deeper(context)) : '';
    blocks.push({ type: 'paragraph', text: `**${label.length > 0 ? label : `Tab ${index + 1}`}**` });
    blocks.push(...renderBlocks(panel.children || [], deeper(context)));
  });
  return blocks;
}

/**
 * Render a details/summary disclosure as a bold summary line and its content.
 * @param element - details element.
 * @param context - conversion context.
 * @returns the rendered blocks.
 */
function detailsBlocks(element, context) {
  const children = element.children || [];
  const summary = children.find((child) => child.type === 'element' && child.tag === 'summary');
  const rest = children.filter((child) => child !== summary);
  const blocks = [];
  if (summary !== undefined) {
    const label = renderInline(summary.children || [], deeper(context));
    if (label.length > 0) blocks.push({ type: 'paragraph', text: `**${label}**` });
  }
  blocks.push(...renderBlocks(rest, deeper(context)));
  return blocks;
}

/**
 * Render one block-level element.
 * @param element - element node.
 * @param context - conversion context.
 * @returns the rendered blocks.
 */
function renderBlockElement(element, context) {
  if (context.depth > MAX_DEPTH) {
    return paragraphBlock([{ type: 'text', text: textContent(element) }], context);
  }
  if (/^h[1-6]$/.test(element.tag)) return headingBlock(element, context);
  switch (element.tag) {
    case 'p':
      return paragraphBlock(element.children || [], context);
    case 'pre':
      return codeBlock(element);
    case 'ul':
    case 'ol':
      return [listBlock(element, context)];
    case 'table':
      return tableBlock(element, context);
    case 'blockquote':
      return [{ type: 'quote', blocks: renderBlocks(element.children || [], deeper(context)) }];
    case 'hr':
      return [{ type: 'hr' }];
    case 'details':
      return detailsBlocks(element, context);
    case 'dt':
    case 'summary': {
      const text = renderInline(element.children || [], deeper(context));
      return text.length > 0 ? [{ type: 'paragraph', text: `**${text}**` }] : [];
    }
    case 'figcaption': {
      const text = renderInline(element.children || [], deeper(context));
      return text.length > 0 ? [{ type: 'paragraph', text }] : [];
    }
    default:
      if (isCodeContainer(element)) return codeBlock(element);
      if (hasTokenPrefix(element, 'theme-admonition')) return admonitionBlock(element, context);
      if (
        hasTokenPrefix(element, 'tabs-container') ||
        hasTokenPrefix(element, 'theme-tabs-container')
      ) {
        return tabsBlocks(element, context);
      }
      return renderBlocks(element.children || [], deeper(context));
  }
}

/**
 * Render a list of nodes as markdown blocks.
 *
 * Runs of inline nodes become paragraphs; block elements are dispatched to their renderer.
 * Elements the reader has no shape for are treated as containers, so an unknown tag never
 * leaks markup and never throws.
 *
 * @param nodes - child nodes of a container.
 * @param context - conversion context.
 * @returns the block list.
 */
function renderBlocks(nodes, context) {
  if (context.depth > MAX_DEPTH) return [];
  const blocks = [];
  let inline = [];
  const flush = () => {
    if (inline.length > 0) {
      blocks.push(...paragraphBlock(inline, context));
      inline = [];
    }
  };
  for (const node of nodes) {
    if (node === context.titleElement) continue;
    if (node.type === 'text') {
      inline.push(node);
      continue;
    }
    if (node.type !== 'element') continue;
    if (isDroppedElement(node)) continue;
    if (BLOCK_TAGS.has(node.tag)) {
      flush();
      blocks.push(...renderBlockElement(node, context));
    } else {
      inline.push(node);
    }
  }
  flush();
  return blocks;
}

/**
 * Render the lines of an indented list block.
 * @param block - list block.
 * @param indent - indentation in spaces.
 * @returns markdown lines.
 */
function listLines(block, indent) {
  const pad = ' '.repeat(indent);
  const lines = [];
  block.items.forEach((item, index) => {
    const marker = block.ordered ? `${block.start + index}.` : '-';
    const blocks = item.blocks;
    if (blocks.length === 0) {
      lines.push(`${pad}${marker}`);
      return;
    }
    const first = blocks[0];
    if (first.type === 'paragraph') {
      lines.push(first.text.length > 0 ? `${pad}${marker} ${first.text}` : `${pad}${marker}`);
    } else {
      lines.push(`${pad}${marker}`);
    }
    for (const child of blocks.slice(1)) {
      if (child.type === 'list') {
        lines.push(...listLines(child, indent + 2));
      } else {
        lines.push('');
        lines.push(...blockLines(child, indent + 2));
      }
    }
  });
  return lines;
}

/**
 * Render the lines of a blockquote.
 * @param block - quote block.
 * @param indent - indentation in spaces.
 * @returns markdown lines.
 */
function quoteLines(block, indent) {
  const pad = ' '.repeat(indent);
  const inner = block.blocks.length > 0 ? stringifyBlocks(block.blocks).trimEnd().split('\n') : [];
  if (inner.length === 0) return [];
  return inner.map((line) => (line.length === 0 ? `${pad}>` : `${pad}> ${line}`));
}

/**
 * Render the lines of a GFM table.
 * @param block - table block.
 * @param indent - indentation in spaces.
 * @returns markdown lines.
 */
function tableLines(block, indent) {
  const pad = ' '.repeat(indent);
  const header = block.header.length > 0 ? block.header : [];
  if (header.length === 0) return [];
  const row = (cells) => `${pad}| ${cells.join(' | ')} |`;
  const lines = [row(header)];
  lines.push(
    row(
      block.aligns.map((align) => {
        if (align === 'center') return ':---:';
        if (align === 'right') return '---:';
        if (align === 'left') return ':---';
        return '---';
      }),
    ),
  );
  for (const cells of block.rows) lines.push(row(cells));
  return lines;
}

/**
 * Render the lines of one block.
 * @param block - block object.
 * @param indent - indentation in spaces.
 * @returns markdown lines.
 */
function blockLines(block, indent) {
  const pad = ' '.repeat(indent);
  switch (block.type) {
    case 'paragraph':
      return block.text.length > 0 ? [`${pad}${block.text}`] : [];
    case 'heading':
      return [`${pad}${'#'.repeat(block.level)} ${block.text}`];
    case 'hr':
      return [`${pad}---`];
    case 'code': {
      const fence = codeFence(block.code);
      const lines = [`${pad}${fence}${block.lang}`];
      for (const line of block.code.split('\n')) lines.push(line.length > 0 ? `${pad}${line}` : '');
      lines.push(`${pad}${fence}`);
      return lines;
    }
    case 'quote':
      return quoteLines(block, indent);
    case 'list':
      return listLines(block, indent);
    case 'table':
      return tableLines(block, indent);
    default:
      return [];
  }
}

/**
 * Serialize a block list to markdown.
 * @param blocks - block objects.
 * @returns markdown blocks separated by one blank line and ending with one newline.
 */
function stringifyBlocks(blocks) {
  const parts = [];
  for (const block of blocks) {
    const lines = blockLines(block, 0);
    while (lines.length > 0 && lines[0].trim() === '') lines.shift();
    while (lines.length > 0 && lines[lines.length - 1].trim() === '') lines.pop();
    if (lines.length === 0) continue;
    parts.push(lines.join('\n'));
  }
  if (parts.length === 0) return '';
  return `${parts.join('\n\n')}\n`;
}

/**
 * Convert one Apache Paimon documentation page to reader-safe markdown.
 *
 * @param html - the server-rendered HTML of a documentation page.
 * @param options - conversion options.
 * @param options.pageUrl - absolute URL of the page, used as the base for relative links.
 * @param options.resolveLink - maps an absolute same-version documentation URL to a catalog
 *   slug; return null/undefined for a URL the catalog does not know (it then stays absolute).
 * @returns `{ title, description, markdown }`, with no raw HTML/JSX in `markdown`.
 */
export function convertDocPage(html, options = {}) {
  const root = parseHtml(html);
  const container = findDocContainer(root);
  const { title, element } = extractTitle(container, root);
  const description = extractDescription(root);
  const context = {
    pageUrl: normalizePageUrl(options.pageUrl),
    resolveLink: typeof options.resolveLink === 'function' ? options.resolveLink : null,
    titleElement: element,
    inCell: false,
    inLabel: false,
    inEmphasis: false,
    depth: 0,
  };
  const blocks = renderBlocks(container.children || [], context);
  return { title, description, markdown: stringifyBlocks(blocks) };
}
