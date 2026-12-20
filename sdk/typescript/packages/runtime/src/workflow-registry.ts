import type { JsonObject, JsonValue } from '@flektor-io/contracts';
import { FlektorPortError } from '@flektor-io/contracts';

export type WorkflowRegistryDecision = {
  readonly registration: JsonObject;
  readonly outcome: 'Created' | 'Deduplicated';
};

export function registerWorkflowRecord(
  records: Map<string, JsonObject>,
  record: JsonObject,
): WorkflowRegistryDecision {
  const registration = readRegistration(record);
  const key = registryKey(registration);
  const definitionKey = registryDefinitionKey(registration);
  const existing = records.get(key);
  if (existing !== undefined) {
    const existingRegistration = readRegistration(existing);
    if (
      readDigest(existingRegistration) === readDigest(registration) &&
      readOwnerKey(existingRegistration) === readOwnerKey(registration)
    ) {
      const versionTag = registration.versionTag;
      if (typeof versionTag === 'string') {
        const tagged = findTaggedRecord(records, definitionKey, versionTag);
        if (tagged !== undefined && tagged[0] !== key)
          throw registryError(
            'WORKFLOW_REGISTRY_CONFLICT',
            `Workflow registration conflicts because tag ${versionTag} already points to another identity`,
            'conflict',
          );
        records.set(key, withVersionTag(existing, versionTag));
      }
      return {
        registration: cloneJson(existingRegistration),
        outcome: 'Deduplicated',
      };
    }
    throw registryError(
      'WORKFLOW_REGISTRY_CONFLICT',
      'Workflow registration conflicts with the existing owner or digest for this identity',
      'conflict',
    );
  }
  const versionTag = registration.versionTag;
  if (typeof versionTag === 'string') {
    const tagged = findTaggedRecord(records, definitionKey, versionTag);
    if (tagged !== undefined)
      throw registryError(
        'WORKFLOW_REGISTRY_CONFLICT',
        `Workflow registration conflicts because tag ${versionTag} already points to another digest`,
        'conflict',
      );
  }
  const storedRecord =
    typeof versionTag === 'string'
      ? withVersionTag({ ...record, registration }, versionTag)
      : { ...record, registration };
  records.set(key, cloneJson(storedRecord));
  return { registration: cloneJson(registration), outcome: 'Created' };
}

export function lookupWorkflowRecord(
  records: Map<string, JsonObject>,
  scope: JsonObject,
  definitionId: string,
  selector: JsonValue,
): JsonObject | undefined {
  const prefix = `${scopeKey(scope)}/${definitionId}/`;
  const matchingRecords = [...records.entries()].filter(([key]) =>
    key.startsWith(prefix),
  );
  const candidates = matchingRecords.map(([, record]) =>
    readRegistration(record),
  );
  const version = selectedVersion(candidates, selector, matchingRecords);
  const registration = candidates.find(
    (candidate) => readVersion(candidate) === version,
  );
  if (registration === undefined) return undefined;
  return [...records.values()].find((record) => {
    const candidate = readRegistration(record);
    return (
      registryKey(candidate) === registryKey(registration) &&
      readVersion(candidate) === readVersion(registration)
    );
  });
}

function readRegistration(record: JsonObject): JsonObject {
  const registration = record.registration;
  if (!isObject(registration))
    throw registryError(
      'WORKFLOW_REGISTRY_INVALID',
      'workflow registry record has no registration object',
      'terminal',
    );
  return registration;
}

function readDigest(registration: JsonObject): string {
  const artifact = registration.artifact;
  if (!isObject(artifact) || typeof artifact.digest !== 'string')
    throw registryError(
      'WORKFLOW_REGISTRY_INVALID',
      'workflow registry registration has no artifact digest',
      'terminal',
    );
  return artifact.digest;
}

function readOwnerKey(registration: JsonObject): string {
  const direct = registration.ownerKey;
  if (typeof direct === 'string') return direct;
  const program = registration.program;
  if (isObject(program) && typeof program.ownerKey === 'string')
    return program.ownerKey;
  return 'graph';
}

function readVersion(registration: JsonObject): string {
  if (typeof registration.version !== 'string')
    throw registryError(
      'WORKFLOW_REGISTRY_INVALID',
      'workflow registry registration has no version',
      'terminal',
    );
  return registration.version;
}

function registryKey(registration: JsonObject): string {
  return `${registryDefinitionKey(registration)}/${readVersion(registration)}`;
}

function registryDefinitionKey(registration: JsonObject): string {
  if (typeof registration.definitionId !== 'string')
    throw registryError(
      'WORKFLOW_REGISTRY_INVALID',
      'workflow registry registration has no definition id',
      'terminal',
    );
  if (!isObject(registration.scope))
    throw registryError(
      'WORKFLOW_REGISTRY_INVALID',
      'workflow registry registration has no scope',
      'terminal',
    );
  return `${scopeKey(registration.scope)}/${registration.definitionId}`;
}

function findTaggedRecord(
  records: Map<string, JsonObject>,
  definitionKey: string,
  versionTag: string,
): [string, JsonObject] | undefined {
  return [...records.entries()].find(([, record]) => {
    const registration = readRegistration(record);
    return (
      registryDefinitionKey(registration) === definitionKey &&
      recordHasVersionTag(record, versionTag)
    );
  });
}

function recordHasVersionTag(record: JsonObject, versionTag: string): boolean {
  const tags = record.registryTags;
  if (Array.isArray(tags) && tags.every((tag) => typeof tag === 'string'))
    return tags.includes(versionTag);
  return readRegistration(record).versionTag === versionTag;
}

function withVersionTag(record: JsonObject, versionTag: string): JsonObject {
  const priorTags = record.registryTags;
  const tags = Array.isArray(priorTags)
    ? priorTags.filter((tag): tag is string => typeof tag === 'string')
    : typeof readRegistration(record).versionTag === 'string'
      ? [readRegistration(record).versionTag as string]
      : [];
  return { ...record, registryTags: [...new Set([...tags, versionTag])] };
}

function scopeKey(scope: JsonObject): string {
  const organizationId = scope.organizationId;
  const projectId = scope.projectId;
  const environment = scope.environment;
  if (
    typeof organizationId !== 'string' ||
    typeof projectId !== 'string' ||
    typeof environment !== 'string'
  )
    throw registryError(
      'WORKFLOW_REGISTRY_INVALID',
      'workflow registry scope is incomplete',
      'terminal',
    );
  return `${organizationId}/${projectId}/${environment}`;
}

function selectedVersion(
  candidates: JsonObject[],
  selector: JsonValue,
  matchingRecords: Array<[string, JsonObject]>,
): string | undefined {
  if (typeof selector === 'string') {
    if (selector === 'latest')
      return candidates.map(readVersion).sort(compareVersions).at(-1);
    if (selector === 'deployment') {
      const record = matchingRecords.find(([, item]) =>
        recordHasVersionTag(item, 'deployment'),
      )?.[1];
      return record === undefined
        ? undefined
        : readVersion(readRegistration(record));
    }
    const record = matchingRecords.find(([, item]) =>
      recordHasVersionTag(item, selector),
    )?.[1];
    return record === undefined
      ? undefined
      : readVersion(readRegistration(record));
  }
  if (!isObject(selector)) return undefined;
  if (typeof selector.version === 'string') return selector.version;
  if (typeof selector.tag === 'string') {
    const tag = selector.tag;
    const record = matchingRecords.find(([, item]) =>
      recordHasVersionTag(item, tag),
    )?.[1];
    return record === undefined
      ? undefined
      : readVersion(readRegistration(record));
  }
  return undefined;
}

function compareVersions(left: string, right: string): number {
  const leftParts = versionParts(left);
  const rightParts = versionParts(right);
  if (leftParts[0] !== rightParts[0]) return leftParts[0] - rightParts[0];
  if (leftParts[1] !== rightParts[1]) return leftParts[1] - rightParts[1];
  if (leftParts[2] !== rightParts[2]) return leftParts[2] - rightParts[2];
  return left.localeCompare(right);
}

function versionParts(version: string): [number, number, number] {
  const parts = version.split('.').map(Number);
  const [major, minor, patch] = parts;
  if (
    parts.length !== 3 ||
    major === undefined ||
    minor === undefined ||
    patch === undefined ||
    parts.some((part) => !Number.isSafeInteger(part) || part < 0)
  )
    throw registryError(
      'WORKFLOW_REGISTRY_INVALID',
      `workflow registry version is invalid: ${version}`,
      'terminal',
    );
  return [major, minor, patch];
}

function cloneJson<T extends JsonValue>(value: T): T {
  return JSON.parse(JSON.stringify(value)) as T;
}

function isObject(value: JsonValue | undefined): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function registryError(
  code: string,
  message: string,
  kind: 'conflict' | 'terminal',
): FlektorPortError {
  return new FlektorPortError({
    code,
    message,
    kind,
    retryable: kind === 'conflict',
    terminal: kind === 'terminal',
  });
}
