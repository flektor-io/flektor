import { digestJson, type JsonValue } from '@flektor-io/types';
import type { Diagnostic, Report } from './diagnostics.js';
import type {
  OperatorDescriptor,
  OperatorManifest,
  PluginCapability,
  PluginTrust,
} from './types.js';

function diagnostic(code: string, message: string): Diagnostic {
  return { code, message, severity: 'error' };
}

export function validateManifest(
  manifest: OperatorManifest,
): Report<OperatorManifest> {
  const diagnostics: Diagnostic[] = [];
  if (!manifest.name)
    diagnostics.push(
      diagnostic('missing_operator_name', 'Operator name is required'),
    );
  if (!manifest.version)
    diagnostics.push(
      diagnostic('missing_operator_version', 'Operator version is required'),
    );
  if (!manifest.package?.name)
    diagnostics.push(
      diagnostic('missing_package_name', 'Package name is required'),
    );
  if (!manifest.inputSchema || typeof manifest.inputSchema !== 'object')
    diagnostics.push(
      diagnostic('missing_input_schema', 'Input schema is required'),
    );
  if (!manifest.outputSchema || typeof manifest.outputSchema !== 'object')
    diagnostics.push(
      diagnostic('missing_output_schema', 'Output schema is required'),
    );
  if (!manifest.package?.version)
    diagnostics.push(
      diagnostic('missing_package_version', 'Package version is required'),
    );
  if (
    manifest.kind !== undefined &&
    (!manifest.kind.includes(':') ||
      manifest.kind.startsWith(':') ||
      manifest.kind.endsWith(':'))
  )
    diagnostics.push(
      diagnostic(
        'invalid_operator_kind',
        'Operator kind must be namespaced with namespace:operation',
      ),
    );
  if (
    manifest.executionModes !== undefined &&
    manifest.executionModes.length === 0
  )
    diagnostics.push(
      diagnostic(
        'missing_execution_modes',
        'At least one execution mode is required',
      ),
    );
  if (
    manifest.compatibleBackends !== undefined &&
    manifest.compatibleBackends.length === 0
  )
    diagnostics.push(
      diagnostic(
        'missing_compatible_backends',
        'At least one compatible backend is required',
      ),
    );
  if (
    manifest.artifact?.digest !== undefined &&
    manifest.artifactDigest !== undefined &&
    manifest.artifact.digest !== manifest.artifactDigest
  )
    diagnostics.push(
      diagnostic(
        'artifact_digest_mismatch',
        'artifact and artifactDigest must match',
      ),
    );
  if (manifest.trust !== undefined && !trusts.includes(manifest.trust))
    diagnostics.push(diagnostic('invalid_trust', 'Unknown plugin trust level'));
  if (
    manifest.manifestDigest !== undefined &&
    manifest.manifestDigest !== manifestDigest(manifest)
  )
    diagnostics.push(
      diagnostic(
        'manifest_digest_mismatch',
        'manifestDigest does not match the canonical manifest',
      ),
    );
  for (const capability of manifest.capabilities ?? [])
    if (!capabilities.includes(capability))
      diagnostics.push(
        diagnostic(
          'invalid_capability',
          `Unknown plugin capability: ${capability}`,
        ),
      );
  for (const [name, value] of Object.entries(manifest.resourceLimits ?? {}))
    if (value !== undefined && (!Number.isInteger(value) || value <= 0))
      diagnostics.push(
        diagnostic(
          'invalid_resource_limit',
          `${name} must be a positive integer`,
        ),
      );
  return { value: manifest, diagnostics, valid: diagnostics.length === 0 };
}

const trusts: PluginTrust[] = ['trusted', 'sandboxed', 'untrusted'];
const capabilities: PluginCapability[] = [
  'network',
  'filesystem',
  'secrets',
  'state',
  'artifacts',
];

export function manifestDigest(manifest: OperatorManifest): string {
  const { manifestDigest: _, ...content } = manifest;
  return digestJson(content as unknown as JsonValue);
}

export function validateOperatorDescriptor(
  descriptor: OperatorDescriptor,
): void {
  if (!descriptor.kind.trim())
    throw new Error('Operator descriptor kind is required');
  if (
    !Number.isSafeInteger(descriptor.schemaVersion) ||
    descriptor.schemaVersion < 1
  )
    throw new Error(
      `Operator ${descriptor.kind} must declare a positive schema version`,
    );
  if (
    Object.keys(descriptor.configSchema).length === 0 ||
    Object.keys(descriptor.outputSchema).length === 0
  )
    throw new Error(
      `Operator ${descriptor.kind} must declare configuration and output schemas`,
    );
  const entries = [
    ...(descriptor.capabilities ?? []),
    ...(descriptor.requiredPorts ?? []),
    ...(descriptor.requiredAssets ?? []),
  ];
  if (entries.some((entry) => entry.trim().length === 0))
    throw new Error(
      `Operator ${descriptor.kind} contains an empty contract entry`,
    );
}
