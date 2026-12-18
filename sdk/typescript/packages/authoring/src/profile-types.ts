export type AuthoringMessagingProfile = {
  readonly resources?: readonly string[];
  readonly subscriptions?: Readonly<Record<string, readonly string[]>>;
};

export type AuthoringEgressProfile = {
  readonly originCount: number;
  readonly originsIncluded: boolean;
  readonly allowedOrigins?: readonly string[];
};

export type AuthoringProfileLimits = {
  readonly documentBytes?: number;
  readonly nodes?: number;
  readonly depth?: number;
};

export type AuthoringProfile = {
  readonly version: '1.0.0';
  readonly catalogDigest: string;
  readonly builtAt?: string;
  readonly operations?: readonly string[];
  readonly connectionProfiles?: Readonly<Record<string, readonly string[]>>;
  readonly messaging?: AuthoringMessagingProfile;
  readonly bindings?: readonly string[];
  readonly secrets?: readonly string[];
  readonly egress?: AuthoringEgressProfile;
  readonly limits?: AuthoringProfileLimits;
};

export type AuthoringHostProfile = Partial<AuthoringProfile> & {
  /** @deprecated Use operations. */
  readonly enabledOperations?: readonly string[];
  /** @deprecated Use connectionProfiles or messaging.resources. */
  readonly bindingNames?: readonly string[];
  /** @deprecated Use messaging.resources. */
  readonly resourceNames?: readonly string[];
  /** @deprecated Use secrets. */
  readonly secretNames?: readonly string[];
  /** @deprecated Use egress.allowedOrigins. */
  readonly egressOrigins?: readonly string[];
};

export type AuthoringProfileArea =
  | 'operations'
  | 'connections'
  | 'messaging'
  | 'secrets'
  | 'egress'
  | 'limits';

export type AuthoringProfileBuilderOptions = {
  readonly operations?: readonly string[];
  readonly secretAliases?: readonly string[];
  readonly includeEgressOrigins?: boolean;
  readonly builtAt?: string;
  readonly maxNodes?: number;
};
