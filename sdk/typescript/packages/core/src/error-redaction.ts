import { isJsonValue, type JsonValue } from '@flektor-io/types';

const REDACTED_VALUE = '••••';
const SENSITIVE_DETAIL_KEYS = new Set([
  'authorization',
  'accesstoken',
  'refreshtoken',
  'idtoken',
  'token',
  'bearer',
  'password',
  'passwd',
  'secret',
  'clientsecret',
  'apikey',
  'accesskey',
  'secretkey',
  'privatekey',
  'credential',
  'credentials',
  'session',
  'cookie',
  'signature',
  'prompt',
  'messages',
  'completion',
  'payload',
  'request',
  'response',
  'body',
  'headers',
  'input',
  'output',
]);
const SENSITIVE_TEXT =
  /(authorization|access[_-]?token|refresh[_-]?token|id[_-]?token|token|bearer|password|passwd|secret|client[_-]?secret|api[_-]?key|access[_-]?key|secret[_-]?key|private[_-]?key|credential|session|cookie|signature)(["']?\s*[:=]\s*)(?:"[^"]*"|'[^']*'|[^\s,;}&]+)/gi;

export function redactErrorText(value: string): string {
  const redacted = value.replace(
    SENSITIVE_TEXT,
    (_match, key: string, separator: string) =>
      `${key}${separator}${REDACTED_VALUE}`,
  );
  const characters = [...redacted];
  if (characters.length <= 512) return redacted;
  return `${characters.slice(0, 512).join('')}… (+${characters.length - 512} caracteres omitidos)`;
}

export function safeErrorDetails(
  value: unknown,
): Readonly<Record<string, JsonValue>> | undefined {
  if (
    typeof value !== 'object' ||
    value === null ||
    Array.isArray(value) ||
    !isJsonValue(value)
  )
    return undefined;
  const redact = (key: string, item: JsonValue): JsonValue => {
    const normalized = key.replace(/[^a-z0-9]/gi, '').toLowerCase();
    if (SENSITIVE_DETAIL_KEYS.has(normalized)) return REDACTED_VALUE;
    if (typeof item === 'string') return redactErrorText(item);
    if (Array.isArray(item)) return item.map((child) => redact('', child));
    if (typeof item === 'object' && item !== null)
      return Object.fromEntries(
        Object.entries(item).map(([childKey, child]) => [
          childKey,
          redact(childKey, child),
        ]),
      );
    return item;
  };
  return Object.fromEntries(
    Object.entries(value).map(([key, item]) => [key, redact(key, item)]),
  );
}
