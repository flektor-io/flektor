import type { TimestampMs } from './common.js';

export interface Clock {
  now(): TimestampMs;
}
