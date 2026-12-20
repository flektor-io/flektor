import Ajv2020, {
  type AnySchema,
  type ValidateFunction,
} from 'ajv/dist/2020.js';
import { describe, expect, test } from 'bun:test';
import { readFileSync, readdirSync } from 'node:fs';
import { resolve } from 'node:path';

import {
  ContractFormats,
  Rfc3339DateTime,
  Rfc3986Uri,
} from '../contract-formats';

class ContractFixtureSuite {
  private static readonly root = resolve(import.meta.dirname, '../../../..');

  static createAjv(): Ajv2020 {
    const ajv = new Ajv2020({
      allErrors: true,
      allowUnionTypes: true,
      strict: false,
      validateFormats: true,
      logger: ContractFormats.logger(),
    });
    ContractFormats.register(ajv);

    const schemaDirectory = resolve(
      ContractFixtureSuite.root,
      'contracts/1.0.0/schemas',
    );
    const schemas = new Map<string, AnySchema>();
    for (const file of readdirSync(schemaDirectory).filter((entry) =>
      entry.endsWith('.json'),
    )) {
      const source = JSON.parse(
        readFileSync(resolve(schemaDirectory, file), 'utf8'),
      ) as Record<string, unknown>;
      schemas.set(
        file,
        ContractFixtureSuite.normalizeRefs(source) as AnySchema,
      );
    }
    ContractFormats.assertKnown(schemas.values());
    for (const schema of schemas.values()) ajv.addSchema(schema);
    return ajv;
  }

  static readFixture(file: string): Record<string, unknown> {
    return JSON.parse(
      readFileSync(
        resolve(ContractFixtureSuite.root, 'contracts/1.0.0/fixtures', file),
        'utf8',
      ),
    ) as Record<string, unknown>;
  }

  static validator(ajv: Ajv2020, schemaId: string): ValidateFunction {
    const validator = ajv.getSchema(schemaId);
    if (!validator) throw new Error(`Schema validator is missing: ${schemaId}`);
    return validator;
  }

  static hostOptionsInput(): Record<string, unknown> {
    const corpus = ContractFixtureSuite.readFixture('host-options-corpus.json');
    const cases = corpus.cases as Array<Record<string, unknown>>;
    const endpointCase = cases.find(
      (entry) => entry.id === 'explicit-bridge-is-the-sdk-aggregation-endpoint',
    );
    if (!endpointCase)
      throw new Error(
        'Host options fixture is missing the explicit endpoint case',
      );
    return { ...(endpointCase.inputs as Record<string, unknown>) };
  }

  private static normalizeRefs(value: unknown, base?: string): unknown {
    if (Array.isArray(value))
      return value.map((entry) =>
        ContractFixtureSuite.normalizeRefs(entry, base),
      );
    if (typeof value !== 'object' || value === null) return value;
    const object = value as Record<string, unknown>;
    const currentBase = typeof object.$id === 'string' ? object.$id : base;
    return Object.fromEntries(
      Object.entries(object).map(([key, entry]) => {
        if (
          key === '$ref' &&
          typeof entry === 'string' &&
          !entry.startsWith('#')
        )
          return [key, new URL(entry, currentBase).href];
        return [key, ContractFixtureSuite.normalizeRefs(entry, currentBase)];
      }),
    );
  }
}

describe('contract formats', () => {
  test('rfc3339 accepts utc and offset timestamps with fractions', () => {
    // Arrange
    const timestamps = [
      '2024-02-29T23:59:60.123Z',
      '2023-01-31T00:00:00.1+05:30',
      '2000-02-29T12:34:56-23:59',
    ];

    // Act
    const accepted = timestamps.map((timestamp) =>
      Rfc3339DateTime.isValid(timestamp),
    );

    // Assert
    expect(accepted).toEqual([true, true, true]);
  });

  test('rfc3339 rejects impossible dates and out of range fields', () => {
    // Arrange
    const timestamps = [
      '2023-02-29T12:34:56Z',
      '2024-02-30T12:34:56Z',
      '1900-02-29T12:34:56Z',
      '2024-01-01T24:00:00Z',
      '2024-01-01T12:60:00Z',
      '2024-01-01T12:34:61Z',
      '2024-01-01T12:34:56. +00:00',
      '2024-01-01 12:34:56Z',
      '2024-01-01t12:34:56Z',
      '2024-01-01T12:34:56+24:00',
    ];

    // Act
    const accepted = timestamps.map((timestamp) =>
      Rfc3339DateTime.isValid(timestamp),
    );

    // Assert
    expect(accepted).toEqual(timestamps.map(() => false));
  });

  test('uri rejects relative references and spaces but accepts absolute endpoints', () => {
    // Arrange
    const acceptedUris = [
      'https://127.0.0.1:9000/path',
      'artifact://echo',
      'mailto:ops@example.test',
    ];
    const rejectedUris = [
      'relative/path',
      'https://example.test/a b',
      'https://example.test/%ZZ',
      '://example.test',
    ];

    // Act
    const accepted = acceptedUris.map((uri) => Rfc3986Uri.isValid(uri));
    const rejected = rejectedUris.map((uri) => Rfc3986Uri.isValid(uri));

    // Assert
    expect(accepted).toEqual([true, true, true]);
    expect(rejected).toEqual([false, false, false, false]);
  });

  test('mutated runtime config with invalid timestamp fails the format keyword', () => {
    // Arrange
    const ajv = ContractFixtureSuite.createAjv();
    const validator = ContractFixtureSuite.validator(
      ajv,
      'https://flektor.io/contracts/1.0.0/schemas/runtime-config.schema.json',
    );
    const validFixture = ContractFixtureSuite.readFixture(
      'runtime-config.snapshot.json',
    );
    const acceptedTimestamps = [
      '2024-02-29T12:34:56Z',
      '2023-01-31T12:34:56.123+05:30',
    ];
    const rejectedTimestamps = [
      'not-a-timestamp',
      '2024-02-31T12:34:56Z',
      '2023-02-29T12:34:56Z',
    ];

    // Act
    const accepted = acceptedTimestamps.map((loadedAt) =>
      validator({ ...validFixture, loadedAt }),
    );
    const rejected = rejectedTimestamps.map((loadedAt) => {
      const invalid = validator({ ...validFixture, loadedAt });
      return {
        valid: invalid,
        formatError: validator.errors?.some(
          (error) =>
            error.keyword === 'format' &&
            error.instancePath === '/loadedAt' &&
            error.params.format === 'date-time',
        ),
      };
    });

    // Assert
    expect(accepted).toEqual([true, true]);
    expect(rejected).toEqual([
      { valid: false, formatError: true },
      { valid: false, formatError: true },
      { valid: false, formatError: true },
    ]);
  });

  test('mutated host options with relative endpoint fails the format keyword', () => {
    // Arrange
    const ajv = ContractFixtureSuite.createAjv();
    const validator = ContractFixtureSuite.validator(
      ajv,
      'https://flektor.io/contracts/1.0.0/schemas/host-options.schema.json',
    );
    const validFixture = ContractFixtureSuite.hostOptionsInput();
    const acceptedEndpoints = [
      'http://127.0.0.1:9001',
      'https://example.test/bridge',
    ];
    const rejectedEndpoints = [
      '/relative/endpoint',
      'https://example.test/path with spaces',
    ];

    // Act
    const accepted = acceptedEndpoints.map((portBridgeEndpoint) =>
      validator({ ...validFixture, portBridgeEndpoint }),
    );
    const rejected = rejectedEndpoints.map((portBridgeEndpoint) => {
      const invalid = validator({ ...validFixture, portBridgeEndpoint });
      return {
        valid: invalid,
        formatError: validator.errors?.some(
          (error) =>
            error.keyword === 'format' &&
            error.instancePath === '/portBridgeEndpoint' &&
            error.params.format === 'uri',
        ),
      };
    });

    // Assert
    expect(accepted).toEqual([true, true]);
    expect(rejected).toEqual([
      { valid: false, formatError: true },
      { valid: false, formatError: true },
    ]);
  });

  test('temporary schema with an unknown format fails the gate', () => {
    // Arrange
    const schema = {
      $id: 'https://flektor.test/schemas/unknown-format.schema.json',
      type: 'object',
      properties: {
        observedAt: { type: 'string', format: 'flektor-custom-format' },
      },
    };

    // Act
    const act = () => ContractFormats.assertKnown([schema]);

    // Assert
    expect(act).toThrow('Unknown JSON Schema formats: flektor-custom-format');
  });

  test('ajv unknown format warning is converted to an error', () => {
    // Arrange
    const ajv = new Ajv2020({
      strict: false,
      validateFormats: true,
      logger: ContractFormats.logger(),
    });
    const schema = {
      $id: 'https://flektor.test/schemas/unregistered-format.schema.json',
      type: 'string',
      format: 'unregistered-format',
    } satisfies AnySchema;

    // Act
    const act = () => ajv.compile(schema);

    // Assert
    expect(act).toThrow(/unknown-format warning/i);
  });

  test('existing valid runtime and host option fixtures still pass', () => {
    // Arrange
    const ajv = ContractFixtureSuite.createAjv();
    const runtimeValidator = ContractFixtureSuite.validator(
      ajv,
      'https://flektor.io/contracts/1.0.0/schemas/runtime-config.schema.json',
    );
    const hostOptionsValidator = ContractFixtureSuite.validator(
      ajv,
      'https://flektor.io/contracts/1.0.0/schemas/host-options.schema.json',
    );
    const runtimeFixture = ContractFixtureSuite.readFixture(
      'runtime-config.snapshot.json',
    );
    const hostOptionsFixture = ContractFixtureSuite.hostOptionsInput();

    // Act
    const runtimeValid = runtimeValidator(runtimeFixture);
    const hostOptionsValid = hostOptionsValidator(hostOptionsFixture);

    // Assert
    expect(runtimeValid).toBe(true);
    expect(hostOptionsValid).toBe(true);
  });
});
