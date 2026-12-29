import { readFile } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import { resolve } from 'node:path';
import { Flektor, Workflow } from '@flektor-io/sdk';
import { createServiceServer } from './service.mjs';

const DEFAULT_DRAIN_DEADLINE_MS = 10_000;
const MAX_DRAIN_DEADLINE_MS = 30_000;
const HOST_CLOSE_TIMEOUT_MS = 5_000;

export async function start() {
  const drainDeadlineMs = readBoundedInteger(
    process.env.FLEKTOR_SERVICE_DRAIN_TIMEOUT_MS,
    DEFAULT_DRAIN_DEADLINE_MS,
    1,
    MAX_DRAIN_DEADLINE_MS,
    'FLEKTOR_SERVICE_DRAIN_TIMEOUT_MS',
  );
  const port = readBoundedInteger(process.env.PORT, 3000, 1, 65_535, 'PORT');
  const service = createServiceServer({
    drainDeadlineMs,
    serviceToken: process.env.FLEKTOR_SERVICE_TOKEN,
  });
  await listen(service.server, port);

  const startup = new AbortController();
  let stopping = false;
  const onSigterm = () => {
    stopping = true;
    startup.abort(new Error('service is shutting down'));
    void service.shutdown().catch((error) => {
      process.stderr.write(`Flektor shutdown failed: ${errorCode(error)}\n`);
      process.exitCode = 1;
    });
  };
  process.once('SIGTERM', onSigterm);

  try {
    const application = await Flektor.create({
      scope: {
        organization: process.env.FLEKTOR_ORGANIZATION ?? 'acme',
        project: process.env.FLEKTOR_PROJECT ?? 'deployment-example',
        environment: process.env.FLEKTOR_ENVIRONMENT ?? 'production',
      },
      isolation: 'process',
      bootstrap: { offline: true, profile: 'service' },
      startupTimeoutMs: 30_000,
      closeTimeoutMs: HOST_CLOSE_TIMEOUT_MS,
      signal: startup.signal,
    });
    if (stopping) {
      await application.close();
      return service;
    }

    const workflowSource = await readFile(new URL('../workflows.yaml', import.meta.url), 'utf8');
    const workflow = Workflow.fromYAML(workflowSource);
    const results = await application.workflows.registerMany([workflow]);
    const registration = results[0];
    if (registration === undefined || registration.outcome === 'failed') {
      const code = registration?.errorCode ?? 'WORKFLOW_REGISTRATION_FAILED';
      await application.close();
      throw new Error(code);
    }
    service.setApplication(application, [[workflow.id, registration.registration]]);
    return service;
  } catch (error) {
    if (!stopping) {
      process.stderr.write(`Flektor startup failed: ${errorCode(error)}\n`);
      process.exitCode = 1;
      await service.shutdown();
    }
    return service;
  }
}

function listen(server, port) {
  return new Promise((resolveListen, rejectListen) => {
    const onError = (error) => rejectListen(error);
    server.once('error', onError);
    server.listen(port, '0.0.0.0', () => {
      server.removeListener('error', onError);
      resolveListen();
    });
  });
}

function readBoundedInteger(raw, fallback, minimum, maximum, name) {
  if (raw === undefined || raw === '') return fallback;
  if (!/^[0-9]+$/.test(raw)) throw new Error(`${name} must be an integer`);
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum)
    throw new Error(`${name} is outside its supported range`);
  return value;
}

function errorCode(error) {
  return typeof error?.code === 'string' ? error.code : 'STARTUP_FAILED';
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href)
  await start();
