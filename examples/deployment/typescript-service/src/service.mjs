import { randomUUID, timingSafeEqual } from 'node:crypto';
import { createServer } from 'node:http';

const MAX_REQUEST_BYTES = 64 * 1024;

export function createServiceServer({
  drainDeadlineMs = 10_000,
  serviceToken,
  log = (entry) => process.stdout.write(`${JSON.stringify(entry)}\n`),
} = {}) {
  if (!Number.isSafeInteger(drainDeadlineMs) || drainDeadlineMs < 1)
    throw new RangeError('drainDeadlineMs must be a positive integer');

  let application;
  let registrations = new Map();
  let ready = false;
  let accepting = true;
  let shutdownPromise;
  const inFlight = new Set();
  const server = createServer((request, response) => {
    void handle(request, response).catch((error) => {
      if (!response.headersSent)
        sendJson(response, 500, { error: 'INTERNAL_ERROR' });
      else response.destroy();
      log({ event: 'request_failed', errorCode: errorCode(error) });
    });
  });
  server.headersTimeout = 15_000;
  server.requestTimeout = 30_000;
  server.keepAliveTimeout = 5_000;

  function setApplication(session, workflowRegistrations) {
    if (!accepting) throw new Error('service is shutting down');
    application = session;
    registrations = new Map(workflowRegistrations);
    ready = true;
    log({ event: 'service_ready', workflows: [...registrations.keys()] });
  }

  async function handle(request, response) {
    const url = new URL(request.url ?? '/', 'http://localhost');
    if (request.method === 'GET' && url.pathname === '/livez') {
      sendJson(response, 200, { status: 'live' });
      return;
    }
    if (request.method === 'GET' && url.pathname === '/readyz') {
      const available = ready && accepting;
      sendJson(response, available ? 200 : 503, {
        status: available ? 'ready' : 'not_ready',
      });
      return;
    }
    if (request.method !== 'POST' || !url.pathname.startsWith('/run/')) {
      sendJson(response, 404, { error: 'NOT_FOUND' });
      return;
    }
    if (!authorized(request, serviceToken)) {
      sendJson(response, 401, { error: 'UNAUTHORIZED' });
      return;
    }
    if (!ready || !accepting || application === undefined) {
      sendJson(response, 503, { error: 'NOT_READY' });
      return;
    }

    let workflowId;
    try {
      workflowId = decodeURIComponent(url.pathname.slice('/run/'.length));
    } catch {
      sendJson(response, 400, { error: 'INVALID_WORKFLOW_ID' });
      return;
    }
    if (!workflowId || workflowId.includes('/')) {
      sendJson(response, 400, { error: 'INVALID_WORKFLOW_ID' });
      return;
    }
    const registration = registrations.get(workflowId);
    if (registration === undefined) {
      sendJson(response, 404, { error: 'WORKFLOW_NOT_FOUND' });
      return;
    }

    let input;
    try {
      input = await readJson(request);
    } catch (error) {
      sendJson(response, error.statusCode ?? 400, {
        error: error.statusCode === 413 ? 'REQUEST_TOO_LARGE' : 'INVALID_JSON',
      });
      return;
    }
    if (!ready || !accepting || application === undefined) {
      sendJson(response, 503, { error: 'NOT_READY' });
      return;
    }

    const requestId = randomUUID();
    log({ event: 'run_started', requestId, workflowId });
    const run = Promise.resolve().then(async () => {
      try {
        const result = await application.run(registration, input);
        log({ event: 'run_completed', requestId, workflowId, status: result.status });
        sendJson(response, 200, {
          ok: result.status === 'succeeded',
          result: {
            executionId: result.executionId,
            runId: result.runId,
            workflowId: result.workflowId,
            workflowVersion: result.workflowVersion,
            status: result.status,
            ...(result.output === undefined ? {} : { output: result.output }),
          },
        });
      } catch (error) {
        log({ event: 'run_failed', requestId, workflowId, errorCode: errorCode(error) });
        sendJson(response, 500, { error: errorCode(error) });
      }
    });
    inFlight.add(run);
    try {
      await run;
    } finally {
      inFlight.delete(run);
    }
  }

  function shutdown() {
    if (shutdownPromise !== undefined) return shutdownPromise;
    accepting = false;
    ready = false;
    const serverClosed = new Promise((resolve) => server.close(() => resolve()));
    shutdownPromise = (async () => {
      let timeout;
      const drained = await Promise.race([
        Promise.allSettled([...inFlight]).then(() => true),
        new Promise((resolve) => {
          timeout = setTimeout(() => resolve(false), drainDeadlineMs);
          timeout.unref?.();
        }),
      ]);
      if (timeout !== undefined) clearTimeout(timeout);
      log({ event: 'shutdown_drain_finished', drained });
      try {
        await application?.close();
      } finally {
        server.closeAllConnections();
        await serverClosed;
        log({ event: 'service_closed' });
      }
    })();
    return shutdownPromise;
  }

  return {
    server,
    setApplication,
    shutdown,
    get isReady() {
      return ready && accepting;
    },
  };
}

async function readJson(request) {
  const chunks = [];
  let total = 0;
  for await (const chunk of request) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += bytes.byteLength;
    if (total > MAX_REQUEST_BYTES) {
      const error = new Error('request body is too large');
      error.statusCode = 413;
      throw error;
    }
    chunks.push(bytes);
  }
  if (total === 0) return {};
  return JSON.parse(Buffer.concat(chunks, total).toString('utf8'));
}

function authorized(request, expectedToken) {
  if (expectedToken === undefined || expectedToken === '') return true;
  const authorization = request.headers.authorization;
  if (typeof authorization !== 'string' || !authorization.startsWith('Bearer '))
    return false;
  const supplied = Buffer.from(authorization.slice('Bearer '.length));
  const expected = Buffer.from(expectedToken);
  return supplied.byteLength === expected.byteLength && timingSafeEqual(supplied, expected);
}

function errorCode(error) {
  return typeof error?.code === 'string' ? error.code : 'EXECUTION_FAILED';
}

function sendJson(response, statusCode, body) {
  if (response.destroyed || response.writableEnded) return;
  const bytes = Buffer.from(JSON.stringify(body));
  response.writeHead(statusCode, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': bytes.byteLength,
    'cache-control': 'no-store',
  });
  response.end(bytes);
}
