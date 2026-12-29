import type { Server } from 'node:http';

export function listenServer(
  server: Server,
  port: number,
  host: string,
): Promise<void> {
  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, host, resolve);
  });
}

export function closeServer(server: Server): Promise<void> {
  return new Promise((resolve, reject) =>
    server.close((error) => (error ? reject(error) : resolve())),
  );
}

export function serverAddress(
  server: Server | undefined,
): { host: string; port: number } | undefined {
  const address = server?.address();
  if (!address || typeof address === 'string') return undefined;
  return { host: address.address, port: address.port };
}
