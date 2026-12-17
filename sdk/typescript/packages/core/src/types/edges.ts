import type { JsonObject } from './json.js';

export type EdgeOutcome = 'succeeded' | 'failed' | 'skipped' | 'timed_out';
export type EdgeErrorFilter = {
  httpStatuses?: readonly number[];
  errorCodes?: readonly string[];
  transportKinds?: readonly string[];
  domainCodes?: readonly string[];
};
export type EdgeNodeRef = {
  node: string;
  on?: EdgeOutcome | null;
  when?: JsonObject | null;
  weight?: number;
};

export type EdgeEndpoint =
  | string
  | EdgeNodeRef
  | { all: EdgeEndpoint[] }
  | { any: EdgeEndpoint[]; select?: 'weighted' | 'exclusive' | null };

export type Edge = {
  from: EdgeEndpoint;
  to: EdgeEndpoint;
  on?: EdgeOutcome | null;
  when?: JsonObject | null;
  error?: EdgeErrorFilter | null;
};

export type IncludeSection = 'consts' | 'sensitiveData' | 'retryProfiles';

export type DocumentInclude = {
  ref: string;
  bring: IncludeSection[];
};
