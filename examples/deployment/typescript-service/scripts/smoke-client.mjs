import { writeFile } from 'node:fs/promises';
import { resolve } from 'node:path';

const response = await fetch('http://127.0.0.1:3000/run/delayed-approval', {
  method: 'POST',
  headers: {
    'content-type': 'application/json',
    ...(process.env.FLEKTOR_SERVICE_TOKEN === undefined
      ? {}
      : { authorization: `Bearer ${process.env.FLEKTOR_SERVICE_TOKEN}` }),
  },
  body: JSON.stringify({ orderId: 'smoke-test' }),
});
const body = await response.json();
const resultPath = resolve(
  process.env.FLEKTOR_CACHE_DIR ?? '/var/cache/flektor',
  'smoke-result.json',
);
await writeFile(resultPath, JSON.stringify({ statusCode: response.status, body }));
if (!response.ok || body.ok !== true) process.exitCode = 1;
