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
 * HTTP carrier for the Paimon Lake settings page.
 *
 * The Settings page is a static Client module and cannot call Host services directly, so
 * this module exposes the runtime manager and the docs reader over one same-origin prefix
 * route. Both callers of these operations — the agent tools and the page — go through the
 * same Host objects; the route layer only serializes them.
 *
 * Every route sits behind the composition's connection trust fence, exactly like the
 * shipped Web plugins, so an unauthenticated peer never reaches a Host capability.
 */

/** Absolute prefix owned by this plugin; nothing else may claim it. */
export const ROUTE_PREFIX = '/paimon';

/** Request bodies are small JSON documents; anything larger is refused at the wire. */
const MAX_BODY_BYTES = 16 * 1024;

/**
 * Send one JSON answer with no caching: every value here is a live environment fact.
 * @param res - the HTTP response.
 * @param status - HTTP status code.
 * @param payload - JSON-serializable body.
 */
function sendJson(res, status, payload) {
  res.statusCode = status;
  res.setHeader('content-type', 'application/json; charset=utf-8');
  res.setHeader('cache-control', 'no-store');
  res.end(JSON.stringify(payload));
}

/**
 * Answer 405 with the methods a path supports.
 * @param res - the HTTP response.
 * @param allow - allowed methods.
 */
function sendMethodNotAllowed(res, allow) {
  res.statusCode = 405;
  res.setHeader('allow', allow);
  res.end();
}

/**
 * Send the plugin's failure envelope.
 * @param res - the HTTP response.
 * @param status - HTTP status code.
 * @param code - stable machine-readable code.
 * @param message - human-readable reason.
 */
function sendFailure(res, status, code, message) {
  sendJson(res, status, { ok: false, error: { code, message } });
}

/**
 * Collect a bounded request body as UTF-8 text.
 * @param req - the HTTP request.
 * @returns the text, `null` past the ceiling, or `undefined` when the body could not be read.
 */
async function readBoundedBody(req) {
  const chunks = [];
  let size = 0;
  try {
    for await (const chunk of req) {
      size += chunk.byteLength;
      if (size > MAX_BODY_BYTES) {
        req.resume();
        return null;
      }
      chunks.push(chunk);
    }
  } catch {
    return undefined;
  }
  return Buffer.concat(chunks).toString('utf8');
}

/**
 * Parse a JSON request body.
 * @param req - the HTTP request.
 * @returns the parsed object, or a `{ failure }` marker describing why it was refused.
 */
async function readJsonBody(req) {
  const mediaType = String(req.headers['content-type'] ?? '').split(';', 1)[0].trim().toLowerCase();
  if (mediaType !== 'application/json') {
    return { failure: { status: 415, code: 'unsupported-media-type', message: 'content-type must be application/json' } };
  }
  const text = await readBoundedBody(req);
  if (text === null) {
    return { failure: { status: 413, code: 'body-too-large', message: `request body must be at most ${MAX_BODY_BYTES} bytes` } };
  }
  if (text === undefined) {
    return { failure: { status: 400, code: 'body-unreadable', message: 'request body could not be read' } };
  }
  try {
    const parsed = JSON.parse(text);
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
      return { failure: { status: 400, code: 'body-not-object', message: 'request body must be a JSON object' } };
    }
    return { value: parsed };
  } catch {
    return { failure: { status: 400, code: 'body-not-json', message: 'request body is not valid JSON' } };
  }
}

/**
 * Answer one route request.
 * @param context - the plugin collaborators.
 * @param pathname - the request path below {@link ROUTE_PREFIX}.
 * @param searchParams - the request's query parameters.
 * @param req - the HTTP request.
 * @param res - the HTTP response.
 */
async function dispatch({ runtime, docs }, pathname, searchParams, req, res) {
  const method = req.method ?? 'GET';
  const route = pathname.replace(/^\/+|\/+$/g, '');

  if (route === 'status') {
    if (method !== 'GET') return sendMethodNotAllowed(res, 'GET');
    /* Bare Status plus the `ok` marker: the page reads `ready`/`python`/`pypaimon` directly. */
    return sendJson(res, 200, { ok: true, ...(await runtime.status()) });
  }

  if (route === 'settings') {
    if (method === 'GET') return sendJson(res, 200, { ok: true, ...runtime.settings() });
    if (method !== 'POST') return sendMethodNotAllowed(res, 'GET, POST');
    const body = await readJsonBody(req);
    if (body.failure !== undefined) return sendFailure(res, body.failure.status, body.failure.code, body.failure.message);
    /* Absent `defaultWarehouse` means "no change"; null clears, a string sets it. */
    const value = body.value.defaultWarehouse;
    if (value !== undefined && value !== null && typeof value !== 'string') {
      return sendFailure(
        res,
        400,
        'invalid-warehouse',
        'body `defaultWarehouse` must be a local directory path, a storage URI, or null to clear it',
      );
    }
    try {
      const snapshot = await runtime.updateSettings({ defaultWarehouse: value });
      return sendJson(res, 200, { ok: true, ...snapshot });
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (error?.code === 'INVALID_WAREHOUSE') return sendFailure(res, 400, 'invalid-warehouse', message);
      return sendFailure(res, 500, 'settings-failed', message);
    }
  }

  if (route === 'versions') {
    if (method !== 'GET') return sendMethodNotAllowed(res, 'GET');
    const url = new URL(String(req.url), 'http://localhost');
    const refresh = ['1', 'true', 'yes'].includes(String(url.searchParams.get('refresh') ?? '').toLowerCase());
    return sendJson(res, 200, await runtime.listVersions({ refresh }));
  }

  if (route === 'install') {
    if (method === 'GET') {
      return sendJson(res, 200, { ok: true, job: runtime.installStatus() });
    }
    if (method !== 'POST') return sendMethodNotAllowed(res, 'GET, POST');
    const body = await readJsonBody(req);
    if (body.failure !== undefined) return sendFailure(res, body.failure.status, body.failure.code, body.failure.message);
    const version = body.value.version;
    if (typeof version !== 'string' || version.trim().length === 0) {
      return sendFailure(res, 400, 'invalid-version', 'body must carry a non-empty string `version`');
    }
    try {
      const job = await runtime.install(version.trim());
      return sendJson(res, 200, { ok: true, job });
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      return sendFailure(res, message.includes('in progress') ? 409 : 500, 'install-refused', message);
    }
  }

  if (route === 'uninstall') {
    if (method !== 'POST') return sendMethodNotAllowed(res, 'POST');
    try {
      return sendJson(res, 200, { ok: true, status: await runtime.uninstall() });
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      return sendFailure(res, 500, 'uninstall-failed', message);
    }
  }

  if (route === 'docs') {
    if (method !== 'GET') return sendMethodNotAllowed(res, 'GET');
    const refresh = ['1', 'true', 'yes'].includes(String(searchParams.get('refresh') ?? '').toLowerCase());
    try {
      /* The catalog is read from paimon.apache.org: a cold cache can take a few seconds, and an
       * unreachable site is reported as 502 so the page can offer Retry instead of an empty rail. */
      return sendJson(res, 200, { ok: true, ...(await docs.index({ refresh })) });
    } catch (error) {
      const code = error?.code === 'DOCS_OFFLINE' ? 'docs-offline' : 'docs-unavailable';
      return sendFailure(res, 502, code, error instanceof Error ? error.message : String(error));
    }
  }

  if (route.startsWith('docs/')) {
    if (method !== 'GET') return sendMethodNotAllowed(res, 'GET');
    const slug = route.slice('docs/'.length);
    let document;
    try {
      document = await docs.read(slug);
    } catch (error) {
      const code = error?.code === 'DOC_UNAVAILABLE' ? 'doc-unavailable' : 'docs-unavailable';
      return sendFailure(res, 502, code, error instanceof Error ? error.message : String(error));
    }
    if (document === null) return sendFailure(res, 404, 'doc-not-found', `no Apache Paimon document with slug "${slug}"`);
    return sendJson(res, 200, { ok: true, ...document });
  }

  return sendFailure(res, 404, 'not-found', `no paimon route "${pathname}"`);
}

/**
 * Register the plugin's one prefix route.
 * @param options - `{ webServer, connection, runtime, docs, logger }`.
 * @returns the route disposer.
 */
export function registerPaimonRoutes({ webServer, connection, runtime, docs, logger }) {
  return webServer.register({
    kind: 'prefix',
    path: ROUTE_PREFIX,
    handler: async (req, res) => {
      const url = new URL(String(req.url), 'http://localhost');
      const pathname = url.pathname;
      let suffix = pathname.slice(ROUTE_PREFIX.length);
      if (suffix === '') suffix = '/';

      /* The fence answers with the status code it refused; an admitted request continues. */
      const rejection = connection?.requestRejection?.(req);
      if (rejection !== undefined) {
        res.statusCode = rejection;
        res.end();
        return;
      }

      try {
        await dispatch({ runtime, docs }, suffix, url.searchParams, req, res);
      } catch (error) {
        logger?.error?.(`paimon: route ${pathname} failed: ${error instanceof Error ? error.message : String(error)}`);
        if (!res.headersSent) sendFailure(res, 500, 'internal-error', error instanceof Error ? error.message : String(error));
        else res.end();
      }
    },
  });
}
