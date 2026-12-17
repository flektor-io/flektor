import { createHash } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

const root = resolve(import.meta.dirname, '../../..');
const output = resolve(
  import.meta.dirname,
  '../.generated/wasm-decision-table',
);
const wasmFile = 'flektor_decision_table_wasm_bg.wasm';
const wasmPath = resolve(output, wasmFile);
const checksumPath = resolve(output, 'checksum.json');
for (const path of [wasmPath, checksumPath])
  if (!existsSync(path))
    throw new Error(`Missing decision-table WASM file: ${path}`);

const checksum = JSON.parse(readFileSync(checksumPath, 'utf8')) as {
  file?: string;
  sha256?: string;
};
const digest = createHash('sha256')
  .update(readFileSync(wasmPath))
  .digest('hex');
if (checksum.file !== wasmFile || checksum.sha256 !== `sha256:${digest}`)
  throw new Error('Decision-table WASM checksum does not match the artifact');

const binding = (await import(
  pathToFileURL(resolve(output, 'flektor_decision_table_wasm.js')).href
)) as {
  compare_definitions(
    baseJson: string,
    targetJson: string,
    optionsJson: string,
  ): string;
  analyze_decision_table_coverage(assetJson: string): string;
};
const corpus = JSON.parse(
  readFileSync(
    resolve(root, 'contracts/1.0.0/fixtures/decision-table-coverage.json'),
    'utf8',
  ),
) as {
  cases: readonly {
    readonly id: string;
    readonly asset: unknown;
    readonly expectedCodes: readonly string[];
    readonly overlapRuleIds?: readonly string[];
    readonly truncated: boolean;
  }[];
};

for (const fixture of corpus.cases) {
  const response = JSON.parse(
    binding.analyze_decision_table_coverage(JSON.stringify(fixture.asset)),
  ) as {
    ok: boolean;
    value?: {
      findings: readonly {
        code: string;
        ruleIds: readonly string[];
      }[];
      truncated: boolean;
    };
  };
  if (!response.ok || response.value === undefined)
    throw new Error(`${fixture.id}: decision-table Wasm analysis failed`);
  const actualCodes = response.value.findings.map(({ code }) => code).sort();
  const expectedCodes = [...fixture.expectedCodes].sort();
  if (
    JSON.stringify(actualCodes) !== JSON.stringify(expectedCodes) ||
    response.value.truncated !== fixture.truncated
  )
    throw new Error(
      `${fixture.id}: decision-table Wasm differs from the shared fixture`,
    );
  if (fixture.overlapRuleIds !== undefined) {
    const overlap = response.value.findings.find(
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

const comparisonCorpus = JSON.parse(
  readFileSync(
    resolve(root, 'contracts/1.0.0/fixtures/authoring-definition-diff.json'),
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
const { installRustEngineUtilities } = await import(
  '../packages/types/src/engine.ts'
);
if (
  !installRustEngineUtilities({
    validate_authoring_document: () => '',
    compare_definitions: binding.compare_definitions,
    validate_json_schema: () => '',
    sha256_hex: () => '',
  })
)
  throw new Error('Unable to install generated Rust Wasm authoring utilities');
const { compareDefinitions } = await import(
  '../packages/authoring/src/diff.ts'
);
for (const fixture of comparisonCorpus.cases) {
  const baseJson = JSON.stringify(fixture.base);
  const targetJson = JSON.stringify(fixture.target);
  const optionsJson = JSON.stringify(fixture.options);
  const response = JSON.parse(
    binding.compare_definitions(baseJson, targetJson, optionsJson),
  ) as { ok: boolean; value?: unknown };
  if (
    !response.ok ||
    canonicalJson(response.value) !== canonicalJson(fixture.expected)
  )
    throw new Error(
      `${fixture.id}: authoring Wasm differs from the shared fixture`,
    );
  const typescript = compareDefinitions(
    fixture.base,
    fixture.target,
    fixture.options,
  );
  if (canonicalJson(typescript) !== canonicalJson(fixture.expected))
    throw new Error(
      `${fixture.id}: TypeScript API differs from the shared fixture`,
    );
}

const marker = 'PRIVATE_RULE_VALUE_721';
const privateValueAsset = {
  format: 'flektor.decision-table/v1',
  inputs: [{ name: 'value', type: 'string' }],
  outputs: [{ name: 'decision', type: 'string' }],
  rules: [
    {
      id: 'sensitive-rule',
      when: { value: { eq: marker } },
      then: { decision: 'review' },
    },
  ],
};
const privateValueResponse = binding.analyze_decision_table_coverage(
  JSON.stringify(privateValueAsset),
);
if (privateValueResponse.includes(marker))
  throw new Error('Decision-table Wasm exposed a condition value');

process.stdout.write(
  `Authoring WASM checksum, ${corpus.cases.length} decision-table fixtures, and ${comparisonCorpus.cases.length} definition-diff fixtures are valid\n`,
);

function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  return `{${Object.entries(value as Record<string, unknown>)
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, entry]) => `${JSON.stringify(key)}:${canonicalJson(entry)}`)
    .join(',')}}`;
}
