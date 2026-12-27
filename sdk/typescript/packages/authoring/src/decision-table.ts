import {
  engineValue,
  rustEngineUtilities,
  RustEngineUtilityError,
} from '@flektor-io/types';

export type DecisionTableCoverageAxis = {
  readonly input: string;
  readonly partition: number;
};

export type DecisionTableCoverageFinding = {
  readonly code:
    | 'decision_table_gap'
    | 'decision_table_overlap'
    | 'decision_table_coverage_truncated';
  readonly ruleIds: readonly string[];
  readonly regions: readonly (readonly DecisionTableCoverageAxis[])[];
  readonly regionCount: number;
};

export type DecisionTableCoverageReport = {
  readonly regionsChecked: number;
  readonly findings: readonly DecisionTableCoverageFinding[];
  readonly truncated: boolean;
};

/** Analyzes a versioned decision-table asset without exposing condition values. */
export function analyzeDecisionTableCoverage(
  asset: unknown,
): DecisionTableCoverageReport {
  let assetJson: string | undefined;
  try {
    assetJson = JSON.stringify(asset);
  } catch {
    throw new TypeError('Decision table asset must be JSON serializable');
  }
  if (assetJson === undefined)
    throw new TypeError('Decision table asset must be JSON serializable');

  const analyze = rustEngineUtilities().analyze_decision_table_coverage;
  if (analyze === undefined)
    throw new RustEngineUtilityError(
      'DECISION_TABLE_COVERAGE_UNAVAILABLE',
      'The Rust Wasm build does not expose decision table coverage analysis',
    );
  return engineValue<DecisionTableCoverageReport>(analyze(assetJson));
}
