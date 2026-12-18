import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const output = resolve(import.meta.dirname, '../.generated/wasm');
const decisionTableOutput = resolve(
  import.meta.dirname,
  '../.generated/wasm-decision-table',
);
const wasmPath = resolve(output, 'flektor_sdk_shared_core_wasm_bg.wasm');
const checksumPath = resolve(output, 'checksum.json');
const diagnosticsPath = resolve(
  import.meta.dirname,
  '../../..',
  'contracts/1.0.0/fixtures/validation-diagnostics.json',
);
const decisionTableCoveragePath = resolve(
  import.meta.dirname,
  '../../..',
  'contracts/1.0.0/fixtures/decision-table-coverage.json',
);

for (const path of [wasmPath, checksumPath])
  if (!existsSync(path))
    throw new Error(`Missing generated WASM file: ${path}`);

const checksum = JSON.parse(readFileSync(checksumPath, 'utf8')) as {
  file?: string;
  sha256?: string;
};
const digest = createHash('sha256')
  .update(readFileSync(wasmPath))
  .digest('hex');
if (
  checksum.file !== 'flektor_sdk_shared_core_wasm_bg.wasm' ||
  checksum.sha256 !== `sha256:${digest}`
)
  throw new Error('Generated WASM checksum does not match the artifact');

process.stdout.write('Generated WASM checksum and ABI are valid\n');

const wasmModule = (await import(
  pathToFileURL(resolve(output, 'flektor_sdk_shared_core_wasm.js')).href
)) as {
  validate_authoring_document(documentJson: string): string;
  validate_json_schema(
    schemaJson: string,
    instanceJson: string,
    basePath: string,
  ): string;
  sha256_hex(bytes: Uint8Array): string;
  parse_yaml_strict(yaml: string): string;
  emit_yaml(value: string): string;
  analyze_decision_table_coverage(assetJson: string): string;
  validate_authoring_semantic(
    documentJson: string,
    catalogJson: string,
    profileJson: string,
  ): string;
  validate_authoring_semantic_with_options(
    documentJson: string,
    catalogJson: string,
    profileJson: string,
    allowJson: string,
  ): string;
};
for (const name of [
  'validate_authoring_document',
  'validate_authoring_semantic',
  'validate_authoring_semantic_with_options',
  'validate_json_schema',
  'sha256_hex',
  'parse_yaml_strict',
  'emit_yaml',
] as const)
  if (typeof wasmModule[name] !== 'function')
    throw new Error(`Generated authoring Wasm is missing ${name}`);
const hash = JSON.parse(
  wasmModule.sha256_hex(new TextEncoder().encode('abc')),
) as {
  ok: boolean;
  value: string;
};
if (!hash.ok || hash.value !== createHash('sha256').update('abc').digest('hex'))
  throw new Error('Generated authoring Wasm SHA-256 differs from Node');
const decisionTableWasm = (await import(
  pathToFileURL(resolve(decisionTableOutput, 'flektor_decision_table_wasm.js'))
    .href
)) as {
  compare_definitions(
    baseJson: string,
    targetJson: string,
    optionsJson: string,
  ): string;
  analyze_decision_table_coverage(assetJson: string): string;
};
const { installRustEngineUtilities } = await import(
  '../packages/types/src/engine.ts'
);
if (
  !installRustEngineUtilities({
    ...wasmModule,
    compare_definitions: decisionTableWasm.compare_definitions,
    analyze_decision_table_coverage:
      decisionTableWasm.analyze_decision_table_coverage,
  })
)
  throw new Error('Unable to install generated Rust Wasm utilities');
const { Workflow } = await import('@flektor-io/sdk');
const { OperationCatalog } = await import('../packages/core/src/testing.ts');
const { validateDocument } = await import('../packages/core/src/validate.ts');
const { analyzeDecisionTableCoverage } = await import(
  '../packages/authoring/src/decision-table.ts'
);
const coverageCorpus = JSON.parse(
  readFileSync(decisionTableCoveragePath, 'utf8'),
) as {
  cases: readonly {
    readonly id: string;
    readonly asset: unknown;
    readonly expectedCodes: readonly string[];
    readonly overlapRuleIds?: readonly string[];
    readonly truncated: boolean;
  }[];
};
for (const fixture of coverageCorpus.cases) {
  const report = analyzeDecisionTableCoverage(fixture.asset);
  const actualCodes = report.findings.map(({ code }) => code).sort();
  const expectedCodes = [...fixture.expectedCodes].sort();
  if (
    JSON.stringify(actualCodes) !== JSON.stringify(expectedCodes) ||
    report.truncated !== fixture.truncated
  )
    throw new Error(
      `${fixture.id}: TypeScript coverage differs from the shared fixture`,
    );
  if (fixture.overlapRuleIds !== undefined) {
    const overlap = report.findings.find(
      ({ code }) => code === 'decision_table_overlap',
    );
    if (
      overlap === undefined ||
      JSON.stringify([...overlap.ruleIds].sort()) !==
        JSON.stringify([...fixture.overlapRuleIds].sort())
    )
      throw new Error(
        `${fixture.id}: overlap rule IDs differ from the shared fixture`,
      );
  }
}

type SemanticExpected = {
  code: string;
  severity?: string;
  path?: string;
  subject?: string;
  suggestion?: boolean;
  suggestions?: string[];
  docs?: string;
};
type SemanticCase = {
  id: string;
  module: string;
  input: Record<string, unknown>;
  profile?: { bindings?: string[]; secrets?: string[] };
  expected: SemanticExpected[];
};
type SemanticDiagnostic = {
  code: string;
  severity?: string;
  path?: string;
  subject?: string;
  expected?: string;
  suggestions?: string[];
  docs?: string;
};
type SemanticValue = {
  valid: boolean;
  levelsRun: string[];
  diagnostics: SemanticDiagnostic[];
  compaction?: {
    foldableNodes: number;
    chains: number;
    nodesAfterFolding: number;
  };
};

const diagnosticCorpus = JSON.parse(readFileSync(diagnosticsPath, 'utf8')) as {
  cases: SemanticCase[];
};
const semanticCases = diagnosticCorpus.cases.filter(
  (testCase) => testCase.module === 'authoring_semantic',
);
for (const testCase of semanticCases) {
  const documentJson = JSON.stringify(testCase.input);
  const profileJson =
    testCase.profile === undefined ? '' : JSON.stringify(testCase.profile);
  const response = JSON.parse(
    wasmModule.validate_authoring_semantic(documentJson, '', profileJson),
  ) as { ok: boolean; value?: SemanticValue };
  if (!response.ok || response.value === undefined)
    throw new Error(`${testCase.id}: generated Wasm semantic utility failed`);
  const rust = response.value;
  const expectedKeys = testCase.expected
    .map(({ code, path }) => `${code}\0${path ?? ''}`)
    .sort();
  const actualKeys = rust.diagnostics
    .map(({ code, path }) => `${code}\0${path ?? ''}`)
    .sort();
  if (JSON.stringify(actualKeys) !== JSON.stringify(expectedKeys))
    throw new Error(
      `${testCase.id}: Wasm diagnostics differ from the shared fixture`,
    );
  for (const expected of testCase.expected) {
    const diagnostic = rust.diagnostics.find(
      (candidate) =>
        candidate.code === expected.code && candidate.path === expected.path,
    );
    if (diagnostic === undefined)
      throw new Error(`${testCase.id}: expected diagnostic is missing`);
    if (
      expected.severity !== undefined &&
      diagnostic.severity !== expected.severity
    )
      throw new Error(
        `${testCase.id}: diagnostic severity differs from fixture`,
      );
    if (
      expected.subject !== undefined &&
      diagnostic.subject !== expected.subject
    )
      throw new Error(
        `${testCase.id}: diagnostic subject differs from the fixture`,
      );
    if (expected.docs !== undefined && diagnostic.docs !== expected.docs)
      throw new Error(
        `${testCase.id}: diagnostic docs topic differs from the fixture`,
      );
    if (expected.suggestion === true && diagnostic.expected === undefined)
      throw new Error(`${testCase.id}: expected remediation guidance`);
    if (expected.suggestion === false && diagnostic.expected !== undefined)
      throw new Error(`${testCase.id}: unexpected remediation guidance`);
    if (
      expected.suggestions?.some(
        (suggestion) => !diagnostic.suggestions?.includes(suggestion),
      )
    )
      throw new Error(
        `${testCase.id}: diagnostic suggestions differ from the fixture`,
      );
  }
  const sdk = validateDocument(
    testCase.input as Parameters<typeof validateDocument>[0],
    undefined,
    undefined,
    { level: 'semantic', profile: testCase.profile },
  );
  const sdkKeys = sdk.diagnostics
    .map(({ code, path }) => `${code}\0${path ?? ''}`)
    .sort();
  if (
    JSON.stringify(sdkKeys) !== JSON.stringify(expectedKeys) ||
    JSON.stringify(sdk.levelsRun) !== JSON.stringify(rust.levelsRun) ||
    sdk.valid !== rust.valid ||
    JSON.stringify(sdk.compaction) !== JSON.stringify(rust.compaction)
  )
    throw new Error(
      `${testCase.id}: TypeScript SDK differs from Rust Wasm ${JSON.stringify({
        sdkKeys,
        rustKeys: actualKeys,
        levelsRun: sdk.levelsRun,
        valid: { sdk: sdk.valid, rust: rust.valid },
      })}`,
    );
  if (
    JSON.stringify(rust).includes('USER_VALUE_SENTINEL') ||
    JSON.stringify(sdk.diagnostics).includes('USER_VALUE_SENTINEL')
  )
    throw new Error(
      `${testCase.id}: semantic diagnostics exposed a user value`,
    );
}
const foldableCase = semanticCases.find(
  (testCase) => testCase.id === 'authoring-compaction-foldable-mapping',
);
if (foldableCase === undefined)
  throw new Error('Shared semantic corpus has no foldable mapping case');
const allow = ['foldable_mapping_node'];
const suppressedResponse = JSON.parse(
  wasmModule.validate_authoring_semantic_with_options(
    JSON.stringify(foldableCase.input),
    '',
    '',
    JSON.stringify(allow),
  ),
) as { ok: boolean; value?: SemanticValue };
if (
  !suppressedResponse.ok ||
  suppressedResponse.value === undefined ||
  suppressedResponse.value.compaction !== undefined ||
  suppressedResponse.value.diagnostics.some(
    (diagnostic) => diagnostic.code === 'foldable_mapping_node',
  )
)
  throw new Error('Rust Wasm allow option did not suppress compaction warning');
const suppressedSdk = validateDocument(
  foldableCase.input as Parameters<typeof validateDocument>[0],
  undefined,
  undefined,
  { level: 'semantic', allow },
);
if (
  suppressedSdk.compaction !== undefined ||
  suppressedSdk.diagnostics.some(
    (diagnostic) => diagnostic.code === 'foldable_mapping_node',
  )
)
  throw new Error(
    'TypeScript SDK allow option did not suppress compaction warning',
  );
const { createAuthoringTools } = await import(
  '../packages/authoring/src/session.ts'
);
const authoringTools = createAuthoringTools();
const authoringReport = await authoringTools.validate(foldableCase.input, 'V3');
if (
  !authoringReport.result.diagnostics.some(
    (diagnostic) => diagnostic.code === 'foldable_mapping_node',
  ) ||
  authoringReport.result.compaction?.foldableNodes !== 1
)
  throw new Error(
    'Experimental TypeScript authoring omitted compaction warning',
  );
const authoringSuppressed = await authoringTools.validate(
  foldableCase.input,
  'V3',
  { allow },
);
if (
  authoringSuppressed.result.compaction !== undefined ||
  authoringSuppressed.result.diagnostics.some(
    (diagnostic) => diagnostic.code === 'foldable_mapping_node',
  )
)
  throw new Error(
    'Experimental TypeScript authoring allow option did not suppress warning',
  );
const validCase = semanticCases.find(
  (testCase) => testCase.expected.length === 0,
);
if (validCase === undefined)
  throw new Error('Shared semantic diagnostics fixture has no valid case');
const workflow = Workflow.fromJSON(
  validCase.input as Parameters<typeof Workflow.fromJSON>[0],
);
const publicSdkReport = workflow.validate(undefined, {
  level: 'semantic',
  profile: validCase.profile,
});
if (
  !publicSdkReport.valid ||
  JSON.stringify(publicSdkReport.levelsRun) !==
    JSON.stringify(['structural', 'catalog', 'semantic'])
)
  throw new Error(
    'Public TypeScript Workflow.validate did not run semantic validation',
  );
const catalogReport = validateDocument(
  validCase.input as Parameters<typeof validateDocument>[0],
  new OperationCatalog([], 'fixture'),
  undefined,
  {
    level: 'catalog',
  },
);
if (
  catalogReport.valid ||
  JSON.stringify(catalogReport.levelsRun) !==
    JSON.stringify(['structural', 'catalog']) ||
  !catalogReport.diagnostics.some(
    (diagnostic) => diagnostic.code === 'unknown_operation',
  )
)
  throw new Error(
    'Public TypeScript Workflow.validate did not use its catalog argument',
  );
process.stdout.write(
  `Generated Wasm and TypeScript match ${semanticCases.length} semantic and ${coverageCorpus.cases.length} decision-table coverage fixtures; public SDK validation passed\n`,
);
