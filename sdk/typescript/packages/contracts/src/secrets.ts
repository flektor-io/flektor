import type { MaybePromise, PortCallContext } from './common.js';

export type SecretReference = {
  readonly name: string;
  readonly version?: string;
};

export interface SecretProvider {
  resolve(
    context: PortCallContext,
    reference: SecretReference,
  ): MaybePromise<string | undefined>;
}
