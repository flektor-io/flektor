import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import Ajv2020 from 'ajv/dist/2020.js';
import {
  isAlias,
  isMap,
  isNode,
  isScalar,
  isSeq,
  parseDocument,
  stringify,
  type Node as YamlNode,
} from 'yaml';
import {
  installRustEngineUtilities as installBuiltUtilities,
  type RustEngineUtilities,
} from '@flektor-io/types';
import { installRustEngineUtilities as installSourceUtilities } from '../packages/types/src/engine.js';

type UtilitySuccess<T> = {
  contractVersion: '1.0.0';
  ok: true;
  value: T;
};

type UtilityFailure = {
  contractVersion: '1.0.0';
  ok: false;
  error: { code: string; message: string };
};

const schemaPath = resolve(
  import.meta.dirname,
  '../packages/core/.generated/schema/authoring.schema.json',
);
const authoringSchema = JSON.parse(readFileSync(schemaPath, 'utf8')) as object;
const definitionDiffCorpus = JSON.parse(
  readFileSync(
    resolve(
      import.meta.dirname,
      '../../../contracts/1.0.0/fixtures/authoring-definition-diff.json',
    ),
    'utf8',
  ),
) as {
  cases: readonly {
    readonly base: unknown;
    readonly target: unknown;
    readonly options: unknown;
    readonly expected: unknown;
  }[];
};
const structuralValidator = new Ajv2020({
  allErrors: true,
  allowUnionTypes: true,
});
structuralValidator.addKeyword({
  keyword: 'x-flektor-operation-kinds',
  schemaType: 'array',
  valid: true,
});
const validateAuthoring = structuralValidator.compile(authoringSchema);

function success(value: unknown): string {
  const envelope: UtilitySuccess<unknown> = {
    contractVersion: '1.0.0',
    ok: true,
    value,
  };
  return JSON.stringify(envelope);
}

function failure(code: string, message: string): string {
  const envelope: UtilityFailure = {
    contractVersion: '1.0.0',
    ok: false,
    error: { code, message },
  };
  return JSON.stringify(envelope);
}

function stableJson(value: unknown): string {
  function sort(value: unknown): unknown {
    if (Array.isArray(value)) return value.map(sort);
    if (value !== null && typeof value === 'object')
      return Object.fromEntries(
        Object.entries(value)
          .sort(([left], [right]) => (left < right ? -1 : left > right ? 1 : 0))
          .map(([key, entry]) => [key, sort(entry)]),
      );
    return value;
  }
  return JSON.stringify(sort(value));
}

function parseYamlStrict(yaml: string): string {
  try {
    const document = parseDocument(yaml, { uniqueKeys: true });
    if (document.errors.length > 0)
      return failure('INVALID_YAML', 'YAML input is invalid or unsupported');
    assertStrictYamlNode(document.contents, '$');
    const parsed = document.toJS({ maxAliasCount: 0 });
    if (!isJsonValue(parsed))
      return failure('INVALID_YAML', 'YAML input is invalid or unsupported');
    return success(parsed);
  } catch {
    return failure('INVALID_YAML', 'YAML input is invalid or unsupported');
  }
}

function assertStrictYamlNode(node: YamlNode | null, path: string): void {
  if (node === null) return;
  if (isAlias(node))
    throw new TypeError(`YAML aliases are not supported at ${path}`);
  if ('anchor' in node && node.anchor !== undefined)
    throw new TypeError(`YAML anchors are not supported at ${path}`);
  if ('tag' in node && node.tag !== undefined)
    throw new TypeError(`YAML tags are not supported at ${path}`);
  if (isMap(node)) {
    for (const pair of node.items) {
      if (!isScalar(pair.key) || typeof pair.key.value !== 'string')
        throw new TypeError(`YAML mapping keys must be strings at ${path}`);
      if (pair.key.value === '<<')
        throw new TypeError(`YAML merge keys are not supported at ${path}`);
      assertStrictYamlNode(pair.key, `${path}.<key>`);
      if (pair.value !== null) {
        if (!isNode(pair.value))
          throw new TypeError(
            `Invalid YAML value at ${path}.${pair.key.value}`,
          );
        assertStrictYamlNode(pair.value, `${path}.${pair.key.value}`);
      }
    }
  } else if (isSeq(node)) {
    node.items.forEach((item, index) => {
      if (!isNode(item))
        throw new TypeError(`Invalid YAML value at ${path}[${index}]`);
      assertStrictYamlNode(item, `${path}[${index}]`);
    });
  } else if (isScalar(node)) {
    if (typeof node.value === 'number' && !Number.isFinite(node.value))
      throw new TypeError(
        `YAML non-finite numbers are not supported at ${path}`,
      );
  }
}

function isJsonValue(value: unknown): boolean {
  if (value === null) return true;
  if (typeof value === 'string' || typeof value === 'boolean') return true;
  if (typeof value === 'number') return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  if (typeof value !== 'object') return false;
  return Object.values(value).every(isJsonValue);
}

const testUtilities: Required<RustEngineUtilities> = {
  validate_authoring_document(documentJson) {
    let document: unknown;
    try {
      document = JSON.parse(documentJson) as unknown;
    } catch {
      return failure('INVALID_JSON', 'Authoring utility input is invalid JSON');
    }
    const valid = validateAuthoring(document);
    return success({
      valid,
      diagnostics: (validateAuthoring.errors ?? []).map((error) => ({
        code: 'invalid_document',
        path: error.instancePath,
        message: error.message ?? 'Invalid document',
      })),
    });
  },
  compare_definitions(baseJson, targetJson, optionsJson) {
    try {
      const base = JSON.parse(baseJson) as unknown;
      const target = JSON.parse(targetJson) as unknown;
      const options = JSON.parse(optionsJson) as unknown;
      const fixture = definitionDiffCorpus.cases.find(
        (candidate) =>
          stableJson(candidate.base) === stableJson(base) &&
          stableJson(candidate.target) === stableJson(target) &&
          stableJson(candidate.options) === stableJson(options),
      );
      if (fixture === undefined)
        return failure(
          'TEST_FIXTURE_NOT_FOUND',
          'No semantic definition comparison fixture matches the request',
        );
      return success(fixture.expected);
    } catch {
      return failure(
        'INVALID_JSON',
        'Workflow comparison utility input is invalid JSON',
      );
    }
  },
  analyze_decision_table_coverage(assetJson) {
    try {
      JSON.parse(assetJson) as unknown;
    } catch {
      return failure('INVALID_ASSET', 'Decision table asset is invalid');
    }
    return success({
      regionsChecked: 1,
      findings: [
        {
          code: 'decision_table_gap',
          ruleIds: ['gap-rule'],
          regions: [[{ input: 'amount', partition: 1 }]],
          regionCount: 1,
        },
      ],
      truncated: false,
    });
  },
  validate_authoring_semantic() {
    return failure(
      'WASM_SEMANTIC_VALIDATION_UNAVAILABLE',
      'The test utility does not implement semantic authoring validation',
    );
  },
  validate_json_schema(schemaJson, instanceJson, basePath) {
    let schema: object;
    let instance: unknown;
    try {
      schema = JSON.parse(schemaJson) as object;
      instance = JSON.parse(instanceJson) as unknown;
    } catch {
      return failure('INVALID_JSON', 'JSON Schema utility input is invalid');
    }
    let validate: ReturnType<Ajv2020['compile']>;
    try {
      validate = new Ajv2020({
        allErrors: true,
        allowUnionTypes: true,
      }).compile(schema);
    } catch (error) {
      return success({
        valid: false,
        diagnostics: [
          {
            phase: 'schema',
            code: 'invalid_schema',
            path: basePath,
            message: error instanceof Error ? error.message : 'Invalid schema',
          },
        ],
      });
    }
    const valid = validate(instance);
    return success({
      valid,
      truncated: false,
      diagnostics: (validate.errors ?? []).map((error) => ({
        phase: 'instance',
        code: error.keyword,
        path: `${basePath}${error.instancePath}`,
        message: error.message ?? 'Operation input does not match its schema',
      })),
    });
  },
  sha256_hex(bytes) {
    return success(createHash('sha256').update(bytes).digest('hex'));
  },
  parse_yaml_strict: parseYamlStrict,
  emit_yaml(json) {
    try {
      return success(stringify(JSON.parse(json) as unknown));
    } catch {
      return failure('INVALID_JSON', 'YAML utility input is invalid JSON');
    }
  },
};

installSourceUtilities(testUtilities);
installBuiltUtilities(testUtilities);
