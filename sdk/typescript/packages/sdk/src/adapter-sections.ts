import { FlektorError } from '@flektor-io/core';
import type {
  HostBusinessAuditOptions,
  HostCoordinationOptions,
  HostHttpIngressOptions,
  HostIdentityOptions,
  HostJobQueueOptions,
  HostObjectStorageOptions,
  HostSchemaHostEventSource,
  HostSecretsOptions,
  HostVisibilityOptions,
} from './host-options-types.generated.js';

/** The optional infrastructure sections of the Host options. */
export type HostAdapterSections = {
  readonly secrets?: HostSecretsOptions;
  readonly coordination?: HostCoordinationOptions;
  readonly jobQueue?: HostJobQueueOptions;
  readonly eventSources?: readonly HostSchemaHostEventSource[];
  readonly objectStorage?: HostObjectStorageOptions;
  readonly httpIngress?: HostHttpIngressOptions;
  readonly businessAudit?: HostBusinessAuditOptions;
  readonly visibility?: HostVisibilityOptions;
  /** The OIDC provider that authenticates callers. It selects the `service` profile. */
  readonly identity?: HostIdentityOptions;
};

/**
 * The capability that the native runtime has to declare to serve each section. A section of the
 * PostgreSQL storage needs none, because every service runtime has that storage.
 */
const SECTION_CAPABILITIES: Readonly<
  Record<keyof HostAdapterSections, string | undefined>
> = {
  secrets: 'adapter-vault',
  coordination: 'adapter-redis',
  jobQueue: 'adapter-kafka',
  eventSources: 'adapter-kafka',
  objectStorage: 'adapter-s3',
  httpIngress: 'adapter-http-ingress',
  businessAudit: 'adapter-audit',
  visibility: undefined,
  identity: 'adapter-oidc',
};

const SECTION_NAMES = Object.keys(
  SECTION_CAPABILITIES,
) as (keyof HostAdapterSections)[];

export function selectedAdapterSections(
  options: HostAdapterSections,
): HostAdapterSections {
  return Object.fromEntries(
    SECTION_NAMES.filter((name) => {
      const value = options[name];
      return Array.isArray(value) ? value.length > 0 : value !== undefined;
    }).map((name) => [name, options[name]]),
  );
}

export function usesAdapterSections(options: HostAdapterSections): boolean {
  return Object.keys(selectedAdapterSections(options)).length > 0;
}

/** Fails before startup when the packaged runtime cannot serve a selected section. */
export function requireAdapterCapabilities(
  options: HostAdapterSections,
  capabilities: readonly string[],
): void {
  const sections = Object.keys(
    selectedAdapterSections(options),
  ) as (keyof HostAdapterSections)[];
  for (const section of sections) {
    const capability = SECTION_CAPABILITIES[section];
    if (capability !== undefined && !capabilities.includes(capability))
      throw new FlektorError(
        'CAPABILITY_UNAVAILABLE',
        `the packaged Flektor runtime cannot serve ${section}; update @flektor-io/sdk and its runtime package to a release with ${capability}`,
        { capability, path: section },
      );
  }
}
