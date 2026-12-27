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
