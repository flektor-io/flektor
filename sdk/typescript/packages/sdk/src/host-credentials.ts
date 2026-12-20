import { randomBytes } from 'node:crypto';

export function createManagedHostToken(configuredToken?: string): string {
  return configuredToken ?? randomBytes(64).toString('hex');
}

export function createManagedPortBridgeToken(
  hostToken: string,
  configuredToken?: string,
): string {
  const token = configuredToken ?? randomBytes(64).toString('hex');
  if (Buffer.byteLength(token, 'utf8') < 64)
    throw new TypeError('port bridge token must contain at least 64 bytes');
  if (token === hostToken)
    throw new TypeError('Host and port bridge tokens must be different');
  return token;
}
