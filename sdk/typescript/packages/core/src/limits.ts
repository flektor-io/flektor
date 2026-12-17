export type ResourceLimits = {
  readonly maxDocumentBytes: number;
  readonly maxJsonDepth: number;
  readonly maxNodes: number;
  readonly maxEdges: number;
  readonly maxFanOut: number;
  readonly maxDiagnostics: number;
  readonly maxJournalFacts: number;
  readonly maxJournalBytes: number;
  readonly maxEffects: number;
  readonly maxEffectBytes: number;
};

export const defaultResourceLimits: ResourceLimits = {
  maxDocumentBytes: 1024 * 1024,
  maxJsonDepth: 64,
  maxNodes: 10_000,
  maxEdges: 100_000,
  maxFanOut: 1_000,
  maxDiagnostics: 100,
  maxJournalFacts: 100_000,
  maxJournalBytes: 16 * 1024 * 1024,
  maxEffects: 10_000,
  maxEffectBytes: 1024 * 1024,
};
