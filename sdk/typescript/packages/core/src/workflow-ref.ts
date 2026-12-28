/** A shared latest, version, or tag selector for any registered workflow. */
export class WorkflowRef {
  readonly namespace: string;
  readonly environment: string;
  readonly workflowId: string;
  readonly version?: string;
  readonly versionTag?: string;

  constructor(
    workflowId: string,
    selector:
      | { readonly version: string }
      | { readonly versionTag: string }
      | { readonly latest: true } = { latest: true },
    namespace = 'default',
    environment = 'default',
  ) {
    if (
      !workflowId.trim() ||
      workflowId.trim() !== workflowId ||
      !namespace.trim() ||
      namespace.trim() !== namespace ||
      !environment.trim() ||
      environment.trim() !== environment
    )
      throw new TypeError('workflow reference requires namespace and id');
    const hasVersion = 'version' in selector;
    const hasVersionTag = 'versionTag' in selector;
    const isLatest = 'latest' in selector && selector.latest;
    if (Number(hasVersion) + Number(hasVersionTag) + Number(isLatest) !== 1)
      throw new TypeError(
        'workflow reference requires one version, tag, or latest selector',
      );
    if (hasVersion) {
      const version = (selector as { readonly version: string }).version;
      if (!version.trim() || version.trim() !== version)
        throw new TypeError('workflow version must be non-empty and trimmed');
    } else if (hasVersionTag) {
      const versionTag = (selector as { readonly versionTag: string })
        .versionTag;
      if (!versionTag.trim() || versionTag.trim() !== versionTag)
        throw new TypeError(
          'workflow version tag must be non-empty and trimmed',
        );
    }
    this.namespace = namespace;
    this.environment = environment;
    this.workflowId = workflowId;
    if ('version' in selector) this.version = selector.version;
    else if ('versionTag' in selector) this.versionTag = selector.versionTag;
  }

  static version(
    workflowId: string,
    version: string,
    namespace = 'default',
    environment?: string,
  ) {
    return new WorkflowRef(workflowId, { version }, namespace, environment);
  }

  static latest(
    workflowId: string,
    namespace = 'default',
    environment = 'default',
  ) {
    return new WorkflowRef(
      workflowId,
      { latest: true },
      namespace,
      environment,
    );
  }

  static tag(
    workflowId: string,
    versionTag: string,
    namespace = 'default',
    environment?: string,
  ) {
    return new WorkflowRef(workflowId, { versionTag }, namespace, environment);
  }

  toJSON() {
    return {
      namespace: this.namespace,
      environment: this.environment,
      workflowId: this.workflowId,
      ...(this.version === undefined ? {} : { version: this.version }),
      ...(this.versionTag === undefined ? {} : { versionTag: this.versionTag }),
    };
  }

  toInvocationTarget() {
    return {
      namespace: this.namespace,
      environment: this.environment,
      workflow: this.workflowId,
      ...(this.version === undefined ? {} : { version: this.version }),
      ...(this.versionTag === undefined ? {} : { versionTag: this.versionTag }),
      handler: 'run',
    };
  }
}
