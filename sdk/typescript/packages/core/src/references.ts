import type { JsonValue } from './types/json.js';

export const referencePrefixes = [
  '@config',
  '@consts',
  '@context',
  '@event',
  '@execution',
  '@item',
  '@node',
  '@outcome',
  '@secret',
  '@variables',
] as const;

export type ReferencePrefix = (typeof referencePrefixes)[number];
export type Reference = string & { readonly __flektorReference: unique symbol };

export function reference(prefix: ReferencePrefix, path = ''): Reference {
  const suffix = path.length > 0 ? `.${path.replace(/^\.+/, '')}` : '';
  return `${prefix}${suffix}` as Reference;
}

export const refs = {
  config: (path?: string) => reference('@config', path),
  consts: (path?: string) => reference('@consts', path),
  context: (path?: string) => reference('@context', path),
  event: (path?: string) => reference('@event', path),
  execution: (path?: string) => reference('@execution', path),
  item: (path?: string) => reference('@item', path),
  node: (nodeId: string, path?: string) =>
    reference('@node', [nodeId, 'output', path].filter(Boolean).join('.')),
  nodeStatus: (nodeId: string) => reference('@node', `${nodeId}.status`),
  nodeError: (nodeId: string, path?: string) =>
    reference('@node', [nodeId, 'error', path].filter(Boolean).join('.')),
  outcome: (path?: string) => reference('@outcome', path),
  secret: (key: string) => reference('@secret', key),
  variables: (path?: string) => reference('@variables', path),
};

export function isReference(value: JsonValue): value is Reference {
  return (
    typeof value === 'string' &&
    referencePrefixes.some(
      (prefix) => value === prefix || value.startsWith(`${prefix}.`),
    )
  );
}

export function referencePath(value: Reference): string[] {
  return value.split('.');
}
