import { createServer } from 'node:http';
import { expect, test } from 'bun:test';
import {
  closeServer,
  listenServer,
  serverAddress,
} from '../http-server-utils.js';

test('server lifecycle helpers bind, report the address, and close', async () => {
  const server = createServer();
  expect(serverAddress(server)).toBeUndefined();

  await listenServer(server, 0, '127.0.0.1');
  expect(serverAddress(server)).toMatchObject({ host: '127.0.0.1' });

  await closeServer(server);
});
