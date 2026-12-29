import type { JsonValue } from '@flektor-io/types';

export type HandlerReply =
  | { readonly kind: 'output'; readonly value: JsonValue }
  | { readonly kind: 'failure'; readonly code: string };

/** Deterministic replies consumed by a real engine operator activation. */
export class Handler {
  private constructor(private readonly replies: readonly HandlerReply[]) {}

  static sequence(handlers: readonly Handler[]): Handler {
    return new Handler(handlers.flatMap((handler) => handler.replies));
  }

  static output(value: JsonValue): Handler {
    return new Handler([{ kind: 'output', value }]);
  }

  static fail(code: string): Handler {
    return new Handler([{ kind: 'failure', code }]);
  }

  toJSON(): readonly HandlerReply[] {
    return this.replies;
  }
}
