import Ajv2020 from 'ajv/dist/2020.js';
import { describe, expect, test } from 'bun:test';
import profileSchema from '../generated/authoring-profile.schema.json' with {
  type: 'json',
};
import { authoringCatalogMetadata } from '../catalog.js';
import { buildAuthoringProfile } from '../profile.js';
import { createAuthoringTools } from '../session.js';

describe('authoring profile', () => {
  test('projects names from Host options without copying setting values', () => {
    const profile = buildAuthoringProfile(
      {
        connectorProfile: {
          providerSettings: {
            'flektor-sql': {
              connectionProfiles: {
                'private-db-profile': { dsn: 'dsn-value-sentinel' },
              },
            },
            'flektor-messaging-kafka': {
              bindings: {
                'internal-orders': {
                  bootstrapServers: ['broker-value-sentinel'],
                  subscriptions: {
                    'orders-subscription': {
                      topic: 'topic-value-sentinel',
                      groupId: 'group-value-sentinel',
                    },
                  },
                },
              },
            },
          },
        },
        egressOrigins: ['https://api.example/path?token=egress-value-sentinel'],
        limits: { documentBytes: 4096, maxDepth: 32 },
      },
      {
        operations: ['core.mapping', 'FLEKTOR.SQL:QUERY'],
        secretAliases: ['payments-key'],
        maxNodes: 64,
        builtAt: '2026-11-22T12:00:00Z',
      },
    );

    expect(profile.version).toBe('1.0.0');
    expect(profile.catalogDigest).toBe(
      authoringCatalogMetadata.operationCatalogDigest,
    );
    expect(profile.connectionProfiles?.['flektor-sql']).toEqual([
      'private-db-profile',
    ]);
    expect(profile.messaging).toEqual({
      resources: ['internal-orders'],
      subscriptions: { 'internal-orders': ['orders-subscription'] },
    });
    expect(profile.egress).toEqual({
      originCount: 1,
      originsIncluded: false,
    });
    expect(profile.limits).toEqual({
      documentBytes: 4096,
      nodes: 64,
      depth: 32,
    });
    const serialized = JSON.stringify(profile);
    for (const sentinel of [
      'dsn-value-sentinel',
      'broker-value-sentinel',
      'topic-value-sentinel',
      'group-value-sentinel',
      'egress-value-sentinel',
    ])
      expect(serialized).not.toContain(sentinel);
  });

  test('normalizes opt-in origins and schema rejects value-shaped fields', () => {
    const profile = buildAuthoringProfile(
      { egressOrigins: ['https://api.example:443/private/path?token=hidden'] },
      { includeEgressOrigins: true },
    );
    const validate = new Ajv2020({
      strict: false,
      validateFormats: false,
    }).compile(profileSchema);
    expect(profile.egress).toEqual({
      originCount: 1,
      originsIncluded: true,
      allowedOrigins: ['https://api.example'],
    });
    expect(validate(profile)).toBe(true);
    expect(validate({ ...profile, secretValue: 'credential-sentinel' })).toBe(
      false,
    );
  });

  test('shares only profile areas approved by the authoring session', () => {
    const profile = buildAuthoringProfile(
      {
        connectorProfile: {
          providerSettings: {
            'flektor-messaging-kafka': {
              bindings: { orders: { subscriptions: { created: {} } } },
            },
          },
        },
        egressOrigins: ['https://internal.example'],
      },
      {
        operations: ['core.mapping', 'FLEKTOR.MESSAGING:PUBLISH'],
        secretAliases: ['billing-key'],
      },
    );
    const tools = createAuthoringTools({
      allowedOperations: ['core.mapping'],
      hostProfile: profile,
      allowedProfileAreas: ['messaging', 'secrets', 'operations'],
    });
    const result = tools.getHostProfile().result;
    expect(result?.messaging?.resources).toEqual(['orders']);
    expect(result?.messaging?.subscriptions).toEqual({ orders: ['created'] });
    expect(result?.secrets).toEqual(['billing-key']);
    expect(result?.connectionProfiles).toBeUndefined();
    expect(result?.egress).toBeUndefined();
    expect(result?.operations).toEqual(['core.mapping']);
    expect(
      tools
        .listOperations()
        .result.find((operation) => operation.name === 'core.mapping')?.allowed,
    ).toBe(true);
    expect(
      tools
        .listOperations()
        .result.find(
          (operation) => operation.name === 'FLEKTOR.MESSAGING:PUBLISH',
        )?.allowed,
    ).toBe(false);
  });

  test('validates operation, connection, messaging, secret, and egress profile names', async () => {
    const tools = createAuthoringTools({
      allowedOperations: [
        'core.mapping',
        'FLEKTOR.SQL:QUERY',
        'FLEKTOR.MESSAGING:PUBLISH',
        'FLEKTOR.MESSAGING:CONSUME_WINDOW',
        'FLEKTOR.S3:GET',
      ],
      hostProfile: {
        version: '1.0.0',
        catalogDigest: authoringCatalogMetadata.operationCatalogDigest,
        operations: [
          'core.mapping',
          'FLEKTOR.SQL:QUERY',
          'FLEKTOR.MESSAGING:PUBLISH',
          'FLEKTOR.MESSAGING:CONSUME_WINDOW',
          'FLEKTOR.S3:GET',
        ],
        connectionProfiles: {
          'flektor-sql': ['known-db'],
          'flektor-s3': ['other-db'],
        },
        messaging: {
          resources: ['known-resource'],
          subscriptions: { 'known-resource': ['known-subscription'] },
        },
        secrets: ['known-secret'],
        egress: {
          originCount: 1,
          originsIncluded: true,
          allowedOrigins: ['https://allowed.example'],
        },
      },
      allowedProfileAreas: [
        'operations',
        'connections',
        'messaging',
        'secrets',
        'egress',
      ],
    });

    const operation = await tools.validate(document('core.delay', {}), 'V3');
    expect(operation.result.diagnostics.map(({ code }) => code)).toContain(
      'operation_not_enabled',
    );

    const connection = await tools.validate(
      document('FLEKTOR.SQL:QUERY', {
        connectionProfile: 'other-db',
        driverProfile: 'postgres',
        statement: 'SELECT 1',
      }),
      'V3',
    );
    expect(connection.result.diagnostics.map(({ code }) => code)).toContain(
      'unknown_connection_profile',
    );
    expect(JSON.stringify(connection.result)).not.toContain('other-db');

    const resource = await tools.validate(
      document('FLEKTOR.MESSAGING:PUBLISH', {
        resource: 'unknown-resource',
        destination: 'orders',
        payload: {},
      }),
      'V3',
    );
    expect(resource.result.diagnostics.map(({ code }) => code)).toContain(
      'unknown_messaging_resource',
    );

    const subscription = await tools.validate(
      document('FLEKTOR.MESSAGING:CONSUME_WINDOW', {
        subscription: 'unknown-subscription',
        max_messages: null,
        max_bytes: null,
        max_wait_ms: null,
      }),
      'V3',
    );
    expect(subscription.result.diagnostics.map(({ code }) => code)).toContain(
      'unknown_messaging_subscription',
    );

    const secretAndEgress = await tools.validate(
      document('FLEKTOR.S3:GET', {
        bucket: 'archive',
        key: 'report.csv',
        accessKeyId: '@secret.unknown-secret',
        secretAccessKey: '@secret.unknown-secret',
        endpoint: 'https://blocked.example/private',
      }),
      'V3',
    );
    const codes = secretAndEgress.result.diagnostics.map(({ code }) => code);
    expect(codes).toContain('unknown_secret_name');
    expect(codes).toContain('origin_not_allowed');
    expect(JSON.stringify(secretAndEgress.result)).not.toContain(
      'unknown-secret',
    );
    expect(JSON.stringify(secretAndEgress.result)).not.toContain(
      'blocked.example',
    );
  });

  test('does not validate or disclose profile areas the session excludes', async () => {
    const tools = createAuthoringTools({
      allowedOperations: ['FLEKTOR.SQL:QUERY'],
      hostProfile: {
        version: '1.0.0',
        catalogDigest: authoringCatalogMetadata.operationCatalogDigest,
        connectionProfiles: { 'flektor-sql': ['private-database'] },
        secrets: ['private-secret'],
      },
    });
    const result = await tools.validate(
      document('FLEKTOR.SQL:QUERY', {
        connectionProfile: 'unknown-database',
        driverProfile: 'postgres',
        statement: 'SELECT 1',
        password: '@secret.unknown-secret',
      }),
      'V3',
    );

    const codes = result.result.diagnostics.map(({ code }) => code);
    expect(codes).not.toContain('unknown_connection_profile');
    expect(codes).not.toContain('unknown_secret_name');
    expect(JSON.stringify(result.result)).not.toContain('private-database');
    expect(JSON.stringify(result.result)).not.toContain('private-secret');
    expect(JSON.stringify(tools.getHostProfile().result)).not.toContain(
      'private-database',
    );
  });
});

function document(operation: string, input: Record<string, unknown>) {
  return {
    apiVersion: '1.0.0',
    workflow: { id: 'authoring-profile-test', entry: ['start'] },
    nodes: [{ id: 'start', operation, input }],
  };
}
