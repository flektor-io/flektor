import type {
  OperatorHandler,
  PluginCapability,
  PluginExecutionMode,
} from './types.js';

export type ConnectorPackageManifest = {
  readonly packageId: string;
  readonly namespace: string;
  readonly version: string;
  readonly protocol?: string;
  readonly apiVersion?: number;
  readonly capabilities?: readonly PluginCapability[];
  readonly requiredServices?: readonly string[];
  readonly permissions?: readonly string[];
  readonly executionModes?: readonly PluginExecutionMode[];
  readonly stateCompatibility?: string;
  readonly operatorDescriptorsDigest?: string;
};

export type SidecarPackageManifest = {
  readonly identity: {
    readonly packageId: string;
    readonly packageVersion: string;
    readonly protocol: 'flektor.plugin.v1';
  };
  readonly namespace: string;
  readonly apiVersion: number;
  readonly capabilities?: readonly string[];
  readonly requiredServices?: readonly string[];
  readonly permissions?: readonly string[];
  readonly executionModes: readonly ('in_process' | 'grpc' | 'wasm')[];
  readonly operatorDescriptorsDigest?: string;
};

export type ConnectorRegistration = {
  readonly manifest: ConnectorPackageManifest;
  readonly operators: readonly OperatorHandler[];
};

export type ConnectorSelection = {
  readonly namespace: string;
  readonly version?: string;
  readonly mode?: PluginExecutionMode;
};

export class ConnectorRegistry {
  private readonly connectors = new Map<string, ConnectorRegistration>();

  register(connector: ConnectorRegistration): this {
    validateConnector(connector);
    const key = `${connector.manifest.namespace}@${connector.manifest.version}`;
    if (this.connectors.has(key))
      throw new Error(`Connector is already registered: ${key}`);
    this.connectors.set(key, connector);
    return this;
  }

  get(selection: ConnectorSelection): ConnectorRegistration | undefined {
    return [...this.connectors.values()].find((connector) => {
      const manifest = connector.manifest;
      return (
        manifest.namespace === selection.namespace &&
        (selection.version === undefined ||
          manifest.version === selection.version) &&
        (selection.mode === undefined ||
          manifest.executionModes?.includes(selection.mode) === true)
      );
    });
  }

  list(): readonly ConnectorPackageManifest[] {
    return [...this.connectors.values()].map((connector) => connector.manifest);
  }
}

export function validateConnector(connector: ConnectorRegistration): void {
  const manifest = connector.manifest;
  if (!manifest.packageId || !manifest.namespace || !manifest.version)
    throw new Error('Connector package identity is required');
  if (
    manifest.protocol !== undefined &&
    manifest.protocol !== 'flektor.plugin.v1'
  )
    throw new Error(`Unsupported connector protocol: ${manifest.protocol}`);
  if (
    manifest.apiVersion !== undefined &&
    (!Number.isSafeInteger(manifest.apiVersion) || manifest.apiVersion < 1)
  )
    throw new Error('Connector API version must be a positive integer');
  if ((manifest.executionModes?.length ?? 0) === 0)
    throw new Error('Connector must declare an execution mode');
  if (
    manifest.executionModes?.some(
      (mode) =>
        !['in_process', 'grpc', 'wasm', 'embedded', 'sidecar'].includes(mode),
    )
  )
    throw new Error('Connector contains an unsupported execution mode');
  if (connector.operators.length === 0)
    throw new Error('Connector must expose at least one operator');
  for (const operator of connector.operators) {
    if (!operator.manifest.name.startsWith(`${manifest.namespace}.`))
      throw new Error(
        `Connector operator is outside namespace: ${operator.manifest.name}`,
      );
  }
}

export function validateSidecarPackageManifest(
  manifest: SidecarPackageManifest,
): void {
  if (
    !manifest.identity.packageId ||
    !manifest.identity.packageVersion ||
    manifest.identity.protocol !== 'flektor.plugin.v1'
  )
    throw new Error('Sidecar package identity is invalid');
  if (
    !manifest.namespace ||
    !Number.isSafeInteger(manifest.apiVersion) ||
    manifest.apiVersion < 1
  )
    throw new Error('Sidecar manifest requires namespace and API version');
  if (manifest.executionModes.length === 0)
    throw new Error('Sidecar manifest requires an execution mode');
  const entries = [
    ...(manifest.capabilities ?? []),
    ...(manifest.requiredServices ?? []),
    ...(manifest.permissions ?? []),
    ...manifest.executionModes,
  ];
  if (entries.some((entry) => entry.trim().length === 0))
    throw new Error('Sidecar manifest entries must not be empty');
  if (
    manifest.operatorDescriptorsDigest !== undefined &&
    !/^sha256:[0-9a-f]{64}$/.test(manifest.operatorDescriptorsDigest)
  )
    throw new Error('Sidecar operator descriptor digest must be sha256');
}
