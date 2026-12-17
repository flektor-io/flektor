import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const root = resolve(import.meta.dirname, '../packages/sdk/dist/wasm');
const wasmFile = 'flektor_sdk_shared_core_wasm_bg.wasm';
const required = [wasmFile, 'flektor_sdk_shared_core_wasm.js', 'checksum.json'];
for (const file of required)
  if (!existsSync(resolve(root, file)))
    throw new Error(`SDK package is missing dist/wasm/${file}`);
const digest = createHash('sha256')
  .update(readFileSync(resolve(root, wasmFile)))
  .digest('hex');
const checksum = JSON.parse(
  readFileSync(resolve(root, 'checksum.json'), 'utf8'),
) as { file?: string; sha256?: string };
if (checksum.file !== wasmFile || checksum.sha256 !== `sha256:${digest}`)
  throw new Error('Packaged WASM checksum does not match the artifact');

const utilities = (await import(
  pathToFileURL(resolve(root, 'flektor_sdk_shared_core_wasm.js')).href
)) as Record<string, unknown>;
for (const name of [
  'validate_authoring_document',
  'validate_authoring_semantic',
  'validate_authoring_semantic_with_options',
  'validate_json_schema',
  'sha256_hex',
  'parse_yaml_strict',
  'emit_yaml',
])
  if (typeof utilities[name] !== 'function')
    throw new Error(`Packaged authoring Wasm is missing ${name}`);
const decisionTableDirectory = resolve(root, 'decision-table');
const decisionTableWasm = 'flektor_decision_table_wasm_bg.wasm';
const decisionTableChecksumPath = resolve(
  decisionTableDirectory,
  'checksum.json',
);
const decisionTableModulePath = resolve(
  decisionTableDirectory,
  'flektor_decision_table_wasm.js',
);
for (const path of [
  resolve(decisionTableDirectory, decisionTableWasm),
  decisionTableChecksumPath,
  decisionTableModulePath,
])
  if (!existsSync(path))
    throw new Error(`SDK package is missing ${path.slice(root.length + 1)}`);
const decisionTableDigest = createHash('sha256')
  .update(readFileSync(resolve(decisionTableDirectory, decisionTableWasm)))
  .digest('hex');
const decisionTableChecksum = JSON.parse(
  readFileSync(decisionTableChecksumPath, 'utf8'),
) as { file?: string; sha256?: string };
if (
  decisionTableChecksum.file !== decisionTableWasm ||
  decisionTableChecksum.sha256 !== `sha256:${decisionTableDigest}`
)
  throw new Error('Packaged decision-table WASM checksum does not match');
const decisionTableBinding = (await import(
  pathToFileURL(decisionTableModulePath).href
)) as {
  compare_definitions(
    baseJson: string,
    targetJson: string,
    optionsJson: string,
  ): string;
  analyze_decision_table_coverage(assetJson: string): string;
};
const coverageFixture = JSON.parse(
  readFileSync(
    resolve(
      import.meta.dirname,
      '../../..',
      'contracts/1.0.0/fixtures/decision-table-coverage.json',
    ),
    'utf8',
  ),
) as {
  cases: readonly {
    id: string;
    asset: unknown;
    expectedCodes: readonly string[];
    overlapRuleIds?: readonly string[];
    truncated: boolean;
  }[];
};
const authoringSdk = (await import(
  pathToFileURL(
    resolve(import.meta.dirname, '../packages/sdk/dist/unstable/authoring.js'),
  ).href
)) as {
  analyzeDecisionTableCoverage(asset: unknown): {
    findings: readonly { code: string; ruleIds: readonly string[] }[];
    truncated: boolean;
  };
  compareDefinitions(
    base: unknown,
    target: unknown,
    options?: {
      readonly detectRenames?: boolean;
      readonly includeValues?: boolean;
      readonly sensitivePaths?: readonly string[];
      readonly maxChanges?: number;
    },
  ): unknown;
};
for (const fixture of coverageFixture.cases) {
  const response = JSON.parse(
    decisionTableBinding.analyze_decision_table_coverage(
      JSON.stringify(fixture.asset),
    ),
  ) as { ok: boolean; value?: { truncated: boolean } };
  if (!response.ok || response.value?.truncated !== fixture.truncated)
    throw new Error(`${fixture.id}: packaged decision-table WASM check failed`);
  const authoringReport = authoringSdk.analyzeDecisionTableCoverage(
    fixture.asset,
  );
  const expectedCodes = fixture.expectedCodes;
  if (
    JSON.stringify(authoringReport.findings.map(({ code }) => code).sort()) !==
      JSON.stringify([...expectedCodes].sort()) ||
    authoringReport.truncated !== fixture.truncated
  )
    throw new Error(
      `${fixture.id}: packaged TypeScript API differs from fixture`,
    );
  if (fixture.overlapRuleIds !== undefined) {
    const overlap = authoringReport.findings.find(
      ({ code }) => code === 'decision_table_overlap',
    );
    if (
      overlap === undefined ||
      JSON.stringify([...overlap.ruleIds].sort()) !==
        JSON.stringify([...fixture.overlapRuleIds].sort())
    )
      throw new Error(
        `${fixture.id}: packaged TypeScript overlap IDs differ from fixture`,
      );
  }
}

const comparisonFixture = JSON.parse(
  readFileSync(
    resolve(
      import.meta.dirname,
      '../../..',
      'contracts/1.0.0/fixtures/authoring-definition-diff.json',
    ),
    'utf8',
  ),
) as {
  cases: readonly {
    id: string;
    base: unknown;
    target: unknown;
    options: {
      detectRenames?: boolean;
      includeValues?: boolean;
      sensitivePaths?: readonly string[];
      maxChanges?: number;
    };
    expected: unknown;
  }[];
};
for (const fixture of comparisonFixture.cases) {
  const response = JSON.parse(
    decisionTableBinding.compare_definitions(
      JSON.stringify(fixture.base),
      JSON.stringify(fixture.target),
      JSON.stringify(fixture.options),
    ),
  ) as { ok: boolean; value?: unknown };
  if (
    !response.ok ||
    canonicalJson(response.value) !== canonicalJson(fixture.expected)
  )
    throw new Error(
      `${fixture.id}: packaged authoring Wasm differs from fixture`,
    );
  const packaged = authoringSdk.compareDefinitions(
    fixture.base,
    fixture.target,
    fixture.options,
  );
  if (canonicalJson(packaged) !== canonicalJson(fixture.expected))
    throw new Error(
      `${fixture.id}: packaged TypeScript API differs from fixture`,
    );
}
process.stdout.write(
  `Packaged authoring WASM and SDK match ${coverageFixture.cases.length} decision-table and ${comparisonFixture.cases.length} definition-diff fixtures\n`,
);

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  return `{${Object.entries(value as Record<string, unknown>)
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, entry]) => `${JSON.stringify(key)}:${canonicalJson(entry)}`)
    .join(',')}}`;
}
