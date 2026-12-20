import { FlektorError } from '@flektor-io/core';
import { canonicalBytes, sha256Hex, type JsonValue } from '@flektor-io/types';
import {
  FEATURE_DECISION_CAPABILITY,
  FEATURE_DECISION_CATALOG,
  FEATURE_DECISION_CATALOG_DIGEST,
} from '../.generated/contracts/bundle.js';
import manifest from '../.generated/contracts/manifest.json' with {
  type: 'json',
};
import {
  COMPATIBLE_CONTRACT_DIGESTS,
  CLIENT_CAPABILITIES as GENERATED_CLIENT_CAPABILITIES,
  CONTRACT_DIGEST,
} from '../.generated/contracts/bundle.js';
import type { FlektorEngineClient } from './clients.js';
import type {
  FeatureDecisionDescriptor,
  FeatureDecisionType,
} from './contracts.js';
import { type CallOptions, RpcClientError } from './transport.js';

export const CLIENT_CONTRACT_VERSION = manifest.contractVersion;
export const CLIENT_CONTRACT_DIGEST = CONTRACT_DIGEST;
export const CLIENT_ERROR_CONTRACT_VERSION = '1.0.0';
export const CLIENT_PROTOCOL_RANGE = Object.freeze({ min: 1, max: 1 });
export const CLIENT_CAPABILITIES = GENERATED_CLIENT_CAPABILITIES;

export type ContractVersionPolicy = {
  readonly major: number;
  readonly minSupportedMinor: number;
  readonly maxSupportedMinor: number;
  readonly clientVersion: string;
};

export const CLIENT_CONTRACT_POLICY: ContractVersionPolicy = Object.freeze({
  major: 1,
  minSupportedMinor: 0,
  maxSupportedMinor: 0,
  clientVersion: CLIENT_CONTRACT_VERSION,
});

export type NegotiatedSession = {
  readonly contractVersion: string;
  readonly protocolVersion: number;
  readonly capabilities: readonly string[];
  readonly contractDigest: string;
  readonly productVersion: string;
  readonly errorContractVersion: string;
  readonly featureDecisionCatalogDigest: string;
  readonly featureDecisionCatalog: readonly FeatureDecisionDescriptor[];
};

export type ContractIncompatibilityDetails = {
  readonly clientVersion: string;
  readonly clientSupportedRange: string;
  readonly serverVersion: string;
  readonly clientDigest: string;
  readonly serverDigest: string;
  readonly reason: string;
};

export type NegotiateSessionOptions = {
  readonly policy?: ContractVersionPolicy;
  readonly callOptions?: CallOptions;
};

export type ReadinessNegotiationInput = {
  readonly contractVersion: string;
  readonly capabilities: readonly string[];
  readonly digests?: Readonly<Record<string, string>>;
};

export async function negotiateSession(
  client: FlektorEngineClient,
  options: NegotiateSessionOptions = {},
): Promise<NegotiatedSession> {
  const policy = options.policy ?? CLIENT_CONTRACT_POLICY;
  const request = {
    clientMinVersion: CLIENT_PROTOCOL_RANGE.min,
    clientMaxVersion: CLIENT_PROTOCOL_RANGE.max,
    capabilities: [...CLIENT_CAPABILITIES],
    handshake: true,
    contractDigest: CLIENT_CONTRACT_DIGEST,
    productVersion: CLIENT_CONTRACT_VERSION,
    errorContractVersion: CLIENT_ERROR_CONTRACT_VERSION,
  };
  let response: JsonValue;
  try {
    response = await client.negotiate(request, options.callOptions);
  } catch (error) {
    if (!isNegotiationMismatch(error)) throw error;
    const details = record(errorDetails(error));
    let serverVersion = stringValue(details?.serverVersion);
    const serverDigest =
      stringValue(details?.serverDigest) ??
      stringValue(details?.contractDigest) ??
      stringValue(details?.serverContractDigest);
    try {
      const capabilities = record(
        await client.capabilities({}, options.callOptions),
      );
      serverVersion ??= stringValue(capabilities?.version);
    } catch {}
    throw incompatible(
      policy,
      error instanceof Error ? error.message : String(error),
      serverVersion,
      serverDigest,
      error,
    );
  }
  return validateNegotiatedResponse(response, policy);
}

export function negotiateReadiness(
  readiness: ReadinessNegotiationInput,
  policy: ContractVersionPolicy = CLIENT_CONTRACT_POLICY,
): NegotiatedSession {
  const serverVersion = readiness.contractVersion;
  if (!isCompatibleContractVersion(serverVersion, policy))
    throw incompatible(
      policy,
      'embedded readiness contract version is outside the supported range',
      serverVersion,
    );
  if (!readiness.capabilities.includes(FEATURE_DECISION_CAPABILITY))
    throw incompatible(
      policy,
      'embedded readiness does not advertise deterministic feature decisions',
      serverVersion,
    );
  const contractDigest =
    readiness.digests?.contractDigest ??
    readiness.digests?.contract ??
    'unknown';
  return freezeSession({
    contractVersion: serverVersion,
    protocolVersion: 1,
    capabilities: readiness.capabilities,
    contractDigest,
    productVersion: serverVersion,
    errorContractVersion: CLIENT_ERROR_CONTRACT_VERSION,
    featureDecisionCatalogDigest: FEATURE_DECISION_CATALOG_DIGEST,
    featureDecisionCatalog: FEATURE_DECISION_CATALOG,
  });
}

export function isCompatibleContractVersion(
  version: string,
  policy: ContractVersionPolicy = CLIENT_CONTRACT_POLICY,
): boolean {
  const parsed = parseMajorMinor(version);
  return (
    parsed !== undefined &&
    parsed.major === policy.major &&
    parsed.minor >= policy.minSupportedMinor &&
    parsed.minor <= policy.maxSupportedMinor
  );
}

function validateNegotiatedResponse(
  value: JsonValue,
  policy: ContractVersionPolicy,
): NegotiatedSession {
  const response = record(value);
  if (!response)
    throw incompatible(policy, 'server negotiation response is invalid');
  const serverVersion =
    stringValue(response.contractVersion) ??
    stringValue(response.productVersion) ??
    'unknown';
  const serverDigest = stringValue(response.contractDigest) ?? 'unknown';
  if (!isCompatibleContractVersion(serverVersion, policy))
    throw incompatible(
      policy,
      'server contract version is outside the supported range',
      serverVersion,
      serverDigest,
    );
  if (
    !isCompatibleContractDigest(
      serverDigest,
      CLIENT_CONTRACT_DIGEST,
      COMPATIBLE_CONTRACT_DIGESTS,
    )
  )
    throw incompatible(
      policy,
      'server contract digest differs from the client contract digest',
      serverVersion,
      serverDigest,
    );
  const errorContractVersion = stringValue(response.errorContractVersion);
  if (errorContractVersion !== CLIENT_ERROR_CONTRACT_VERSION)
    throw incompatible(
      policy,
      'server error contract version is incompatible',
      serverVersion,
      serverDigest,
    );
  if (response.protocol !== 'flektor.engine.v1')
    throw incompatible(
      policy,
      'server protocol is incompatible',
      serverVersion,
      serverDigest,
    );
  const protocolVersion = response.version;
  if (
    typeof protocolVersion !== 'number' ||
    !Number.isInteger(protocolVersion) ||
    protocolVersion < CLIENT_PROTOCOL_RANGE.min ||
    protocolVersion > CLIENT_PROTOCOL_RANGE.max
  )
    throw incompatible(
      policy,
      'server protocol version is outside the supported range',
      serverVersion,
      serverDigest,
    );
  const capabilities = response.capabilities;
  if (
    !Array.isArray(capabilities) ||
    capabilities.some((capability) => typeof capability !== 'string')
  )
    throw incompatible(
      policy,
      'server capabilities are invalid',
      serverVersion,
      serverDigest,
    );
  if (!capabilities.includes(FEATURE_DECISION_CAPABILITY))
    throw incompatible(
      policy,
      'server does not advertise deterministic feature decisions',
      serverVersion,
      serverDigest,
    );
  const featureDecisionCatalog = validateFeatureDecisionCatalog(
    response,
    policy,
    serverVersion,
    serverDigest,
  );
  return freezeSession({
    contractVersion: serverVersion,
    protocolVersion,
    capabilities,
    contractDigest: serverDigest,
    productVersion: stringValue(response.productVersion) ?? serverVersion,
    errorContractVersion,
    featureDecisionCatalogDigest: FEATURE_DECISION_CATALOG_DIGEST,
    featureDecisionCatalog,
  });
}

export function isCompatibleContractDigest(
  peerDigest: string,
  currentDigest: string,
  compatibleDigests: readonly string[],
): boolean {
  const normalizedPeer = normalizeDigest(peerDigest);
  return (
    normalizedPeer === normalizeDigest(currentDigest) ||
    compatibleDigests.some(
      (digest) => normalizedPeer === normalizeDigest(digest),
    )
  );
}

function validateFeatureDecisionCatalog(
  response: Record<string, unknown>,
  policy: ContractVersionPolicy,
  serverVersion: string,
  serverDigest: string,
): readonly FeatureDecisionDescriptor[] {
  const digest = stringValue(response.featureDecisionCatalogDigest);
  const rawCatalog = response.featureDecisions ?? [];
  if (!digest || !Array.isArray(rawCatalog) || rawCatalog.length > 64)
    throw incompatible(
      policy,
      'server feature decision catalog metadata is invalid',
      serverVersion,
      serverDigest,
    );
  const catalog: FeatureDecisionDescriptor[] = [];
  for (const item of rawCatalog) {
    const descriptor = record(item);
    const key = stringValue(descriptor?.key);
    const valueType = descriptor?.valueType;
    if (
      !key ||
      !/^[a-z][a-z0-9]*(?:[._-][a-z0-9]+)*$/.test(key) ||
      (valueType !== 'boolean' &&
        valueType !== 'string' &&
        valueType !== 'integer' &&
        valueType !== 'number' &&
        valueType !== 'object') ||
      Object.keys(descriptor ?? {})
        .sort()
        .join(',') !== 'key,valueType'
    )
      throw incompatible(
        policy,
        'server feature decision catalog descriptor is invalid',
        serverVersion,
        serverDigest,
      );
    catalog.push({ key, valueType: valueType as FeatureDecisionType });
  }
  for (let index = 1; index < catalog.length; index += 1) {
    const previous = catalog[index - 1];
    const current = catalog[index];
    if (!previous || !current || compareUtf8(previous.key, current.key) >= 0)
      throw incompatible(
        policy,
        'server feature decision catalog is not in canonical key order',
        serverVersion,
        serverDigest,
      );
  }
  const canonicalCatalog = catalog.map(({ key, valueType }) => ({
    key,
    type: valueType,
  }));
  const expectedDigest = `sha256:${sha256Hex(
    canonicalBytes({ schemaVersion: 1, decisions: canonicalCatalog }),
  )}`;
  const generatedCatalog = FEATURE_DECISION_CATALOG.map((entry) => ({
    key: entry.key,
    valueType: entry.valueType,
  }));
  if (
    digest !== expectedDigest ||
    digest !== FEATURE_DECISION_CATALOG_DIGEST ||
    JSON.stringify(catalog) !== JSON.stringify(generatedCatalog)
  )
    throw incompatible(
      policy,
      'server feature decision catalog differs from the generated contract',
      serverVersion,
      serverDigest,
    );
  return catalog;
}

function freezeSession(value: NegotiatedSession): NegotiatedSession {
  return Object.freeze({
    ...value,
    capabilities: Object.freeze([...value.capabilities]),
    featureDecisionCatalog: Object.freeze(
      value.featureDecisionCatalog.map((descriptor) =>
        Object.freeze({ ...descriptor }),
      ),
    ),
  });
}

function compareUtf8(left: string, right: string): number {
  const leftBytes = new TextEncoder().encode(left);
  const rightBytes = new TextEncoder().encode(right);
  const length = Math.min(leftBytes.length, rightBytes.length);
  for (let index = 0; index < length; index += 1) {
    const difference = (leftBytes[index] ?? 0) - (rightBytes[index] ?? 0);
    if (difference !== 0) return difference;
  }
  return leftBytes.length - rightBytes.length;
}

function incompatible(
  policy: ContractVersionPolicy,
  reason: string,
  serverVersion = 'unknown',
  serverDigest = 'unknown',
  cause?: unknown,
): FlektorError {
  const details: ContractIncompatibilityDetails = {
    clientVersion: policy.clientVersion,
    clientSupportedRange: `${policy.major}.${policy.minSupportedMinor}..${policy.major}.${policy.maxSupportedMinor}`,
    serverVersion,
    clientDigest: CLIENT_CONTRACT_DIGEST,
    serverDigest,
    reason,
  };
  return new FlektorError(
    'CONTRACT_INCOMPATIBLE',
    `Contract incompatible: client ${policy.clientVersion} supports ${details.clientSupportedRange}; server ${serverVersion} uses ${serverDigest}. ${reason}`,
    details,
    { cause },
  );
}

function isNegotiationMismatch(error: unknown): boolean {
  if (!(error instanceof RpcClientError)) return false;
  const code = error.code.toUpperCase();
  return (
    code === '3' ||
    code === '9' ||
    code === 'INVALID_ARGUMENT' ||
    code === 'FAILED_PRECONDITION'
  );
}

function errorDetails(error: unknown): unknown {
  return error instanceof RpcClientError ? error.details : undefined;
}

function record(value: unknown): Record<string, unknown> | undefined {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function stringValue(value: unknown): string | undefined {
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}

function parseMajorMinor(
  value: string,
): { major: number; minor: number } | undefined {
  const match = /^(\d+)\.(\d+)(?:\.\d+)?$/.exec(value);
  if (!match) return undefined;
  const major = Number(match[1]);
  const minor = Number(match[2]);
  if (!Number.isSafeInteger(major) || !Number.isSafeInteger(minor))
    return undefined;
  return { major, minor };
}

function normalizeDigest(value: string): string {
  return value.toLowerCase();
}
