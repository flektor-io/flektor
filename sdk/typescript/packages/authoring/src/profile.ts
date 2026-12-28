import type { HostOptions } from '@flektor-io/sdk/runtime';
import { authoringCatalogMetadata } from './catalog.js';
import type {
  AuthoringProfile,
  AuthoringProfileBuilderOptions,
} from './types.js';

type AuthoringHostOptions = Partial<
  Pick<HostOptions, 'connectorProfile' | 'egressOrigins' | 'limits'>
>;

/** Builds a versioned authoring profile from names in the application's Host options. */
export function buildAuthoringProfile(
  hostOptions: AuthoringHostOptions,
  options: AuthoringProfileBuilderOptions = {},
): AuthoringProfile {
  const connectionProfiles: Record<string, string[]> = {};
  const resources = new Set<string>();
  const subscriptions: Record<string, string[]> = {};
  const connectorProfile = record(hostOptions.connectorProfile);
  const providerSettings = record(connectorProfile?.providerSettings);

  for (const [connector, rawSettings] of Object.entries(
    providerSettings ?? {},
  )) {
    const settings = record(rawSettings);
    const profiles = record(settings?.connectionProfiles);
    if (profiles !== undefined)
      connectionProfiles[connector] = Object.keys(profiles).sort();

    if (!/(messaging|kafka)/i.test(connector)) continue;
    const bindings = record(settings?.bindings);
    for (const [resource, rawBinding] of Object.entries(bindings ?? {})) {
      resources.add(resource);
      const binding = record(rawBinding);
      const resourceSubscriptions = record(binding?.subscriptions);
      if (resourceSubscriptions === undefined) continue;
      subscriptions[resource] = Object.keys(resourceSubscriptions).sort();
    }
  }

  const egressOrigins = hostOptions.egressOrigins ?? [];
  const includeEgressOrigins = options.includeEgressOrigins === true;
  const profile: AuthoringProfile = {
    version: '1.0.0',
    catalogDigest: authoringCatalogMetadata.operationCatalogDigest,
    ...(options.builtAt === undefined ? {} : { builtAt: options.builtAt }),
    ...(options.operations === undefined
      ? {}
      : { operations: sortedUnique(options.operations) }),
    connectionProfiles: sortRecord(connectionProfiles),
    ...(resources.size === 0 && Object.keys(subscriptions).length === 0
      ? {}
      : {
          messaging: {
            resources: [...resources].sort(),
            subscriptions: sortRecord(subscriptions),
          },
        }),
    ...(options.secretAliases === undefined
      ? {}
      : { secrets: sortedUnique(options.secretAliases) }),
    egress: {
      originCount: egressOrigins.length,
      originsIncluded: includeEgressOrigins,
      ...(includeEgressOrigins
        ? { allowedOrigins: sortedUnique(egressOrigins.map(normalizeOrigin)) }
        : {}),
    },
    limits: {
      ...(hostOptions.limits?.documentBytes === undefined
        ? {}
        : { documentBytes: hostOptions.limits.documentBytes }),
      ...(options.maxNodes === undefined ? {} : { nodes: options.maxNodes }),
      ...(hostOptions.limits?.maxDepth === undefined
        ? {}
        : { depth: hostOptions.limits.maxDepth }),
    },
  };
  return profile;
}

function normalizeOrigin(value: string): string {
  let url: URL;
  try {
    url = new URL(value);
  } catch {
    throw new TypeError(
      'Host egress origins are invalid for an authoring profile',
    );
  }
  if (
    (url.protocol !== 'http:' && url.protocol !== 'https:') ||
    url.username.length > 0 ||
    url.password.length > 0
  )
    throw new TypeError(
      'Host egress origins are invalid for an authoring profile',
    );
  return url.origin;
}

function record(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;
}

function sortedUnique(values: readonly string[]): string[] {
  return [...new Set(values)].sort();
}

function sortRecord(
  values: Record<string, readonly string[]>,
): Record<string, readonly string[]> {
  return Object.fromEntries(
    Object.entries(values)
      .sort(([left], [right]) => left.localeCompare(right))
      .map(([name, names]) => [name, sortedUnique(names)]),
  );
}
