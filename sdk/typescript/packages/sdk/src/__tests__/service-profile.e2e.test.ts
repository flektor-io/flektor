import { expect, test } from 'bun:test';
import { create } from '@bufbuild/protobuf';
import {
  HostAdminScopeSchema,
  TenantScopeSchema,
} from '../../../client/.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import { Workflow } from '../authoring.js';
import { Flektor } from '../session.js';

const runServiceTests = process.env.FLEKTOR_SERVICE_E2E === '1';

for (const isolation of ['in_process', 'process'] as const) {
  test.skipIf(!runServiceTests)(
    `service profile runs a decimal workflow in ${isolation} mode`,
    async () => {
      const host = await Flektor.create({
        scope: {
          organization: 'sdk05',
          project: 'service-profile',
          environment: 'test',
        },
        bootstrap: { profile: 'service' },
        isolation,
      });
      try {
        const registration = await host.register(
          Workflow.fromJSON({
            apiVersion: '1.0.0',
            workflow: { id: 'service-decimal', entry: ['finish'] },
            nodes: [
              {
                id: 'finish',
                operation: 'core.end',
                input: {
                  amount: {
                    $decimal: {
                      formula: 'principal + fee',
                      vars: { principal: '1.15', fee: '0.35' },
                      as: 'string',
                    },
                  },
                },
              },
            ],
          }),
        );
        const result = await host.run(registration, {});
        expect(result.status).toBe('succeeded');
        expect(result.output).toEqual({ amount: '1.5' });
      } finally {
        await host.close();
      }
    },
    30_000,
  );
}

for (const isolation of ['in_process', 'process'] as const) {
  test.skipIf(!runServiceTests)(
    `the HTTP connector works when it is selected by name in ${isolation} mode`,
    async () => {
      const server = Bun.serve({
        hostname: '127.0.0.1',
        port: 0,
        fetch: () => Response.json({ name: 'flektor' }),
      });
      const origin = `http://127.0.0.1:${server.port}`;
      const host = await Flektor.create({
        scope: {
          organization: 'local',
          project: 'service-names',
          environment: 'test',
        },
        connectors: ['http'],
        egressOrigins: [origin],
        allowPrivateNetworks: true,
        isolation,
      });
      try {
        const registration = await host.register(
          Workflow.fromJSON({
            apiVersion: '1.0.0',
            workflow: { id: 'service-names', entry: ['fetch'] },
            nodes: [
              {
                id: 'fetch',
                operation: 'FLEKTOR.HTTP:REQUEST',
                input: {
                  url: `${origin}/repository`,
                  method: 'GET',
                  response: { mode: 'envelope' },
                },
              },
              {
                id: 'finish',
                operation: 'core.end',
                input: { name: '@node.fetch.output.body.name' },
              },
            ],
            edges: [{ from: 'fetch', to: 'finish' }],
          }),
        );
        const result = await host.run(registration, {});
        expect(result.status).toBe('succeeded');
        expect(result.output).toEqual({ name: 'flektor' });
      } finally {
        await host.close();
        server.stop(true);
      }
    },
    30_000,
  );
}

for (const isolation of ['in_process', 'process'] as const) {
  test.skipIf(!runServiceTests)(
    `service profile evaluates a pinned native decision table in ${isolation} mode`,
    async () => {
      const payload = {
        format: 'flektor.decision-table/v1',
        hitPolicy: 'first',
        inputs: [{ name: 'age', type: 'integer' }],
        outputs: [{ name: 'tier', type: 'string' }],
        rules: [
          {
            id: 'adult',
            when: { age: { gte: 18 } },
            then: { tier: 'standard' },
          },
          {
            id: 'minor',
            when: { age: { lt: 18 } },
            then: { tier: 'restricted' },
          },
        ],
        default: { tier: 'unknown' },
      };
      const reference = {
        id: 'service-decision',
        version: 1,
        digest:
          'sha256:a12b70fc2ad3bbec51abc64ef3489ceb2013aea4c946254bfb93a682a1eb81ef',
      };
      const host = await Flektor.create({
        scope: {
          organization: 'local',
          project: 'service-decision',
          environment: 'test',
        },
        bootstrap: { profile: 'service' },
        isolation,
        adapters: {
          ports: {
            assetResolverPort: { invoke: () => ({ reference, payload }) },
          },
        },
        connectorProfile: {
          contractVersion: '1.0.0',
          packages: [
            {
              packageId: 'flektor-decision-table',
              namespace: 'flektor.asset',
              version: '0.1.1',
              descriptorDigest:
                'sha256:150effce5a8cd908e0ed6a63215623d40947be90308a39b5269988f3a0e01c05',
              kinds: ['FLEKTOR.ASSET:DECISION_TABLE'],
            },
          ],
          bindings: [],
          permissions: ['asset.resolve'],
          allowEgress: false,
        },
      });
      try {
        const registration = await host.register(
          Workflow.fromJSON({
            apiVersion: '1.0.0',
            workflow: { id: 'service-decision', entry: ['decision'] },
            nodes: [
              {
                id: 'decision',
                operation: 'FLEKTOR.ASSET:DECISION_TABLE',
                input: { asset: reference, values: { age: '@event.age' } },
              },
              {
                id: 'finish',
                operation: 'core.end',
                input: { tier: '@node.decision.output.output.tier' },
              },
            ],
            edges: [{ from: 'decision', to: 'finish' }],
          }),
        );
        const result = await host.run(registration, { age: 25 });
        expect(result.status).toBe('succeeded');
        expect(result.output).toEqual({ tier: 'standard' });
      } finally {
        await host.close();
      }
    },
    30_000,
  );
}

test.skipIf(!runServiceTests)(
  'service profile runs the native data validator',
  async () => {
    const connectorProfile = {
      contractVersion: '1.0.0',
      packages: [
        {
          packageId: 'flektor-data-validation',
          namespace: 'flektor.data',
          version: '0.1.1',
          descriptorDigest:
            'sha256:694945cbd5b283c6ec4bf186cc0fd30ae6b5ae0e0f573243c8ea14b7994a9557',
          kinds: ['FLEKTOR.DATA:VALIDATE'],
        },
      ],
      bindings: [],
      permissions: ['schema.resolve'],
      allowEgress: false,
    };
    const host = await Flektor.create({
      scope: {
        organization: 'sdk05',
        project: 'service-validation',
        environment: 'test',
      },
      bootstrap: { profile: 'service' },
      connectorProfile,
      isolation: 'process',
      admin: {
        enabled: true,
        policy: {
          token: 'a'.repeat(64),
          roles: { host: 'host_administrator' },
        },
      },
    });
    try {
      const admin = host.admin;
      if (admin === undefined)
        throw new Error('Host administration is disabled');
      await admin.setTenantOperatorAllowSet(
        {
          commandId: 'service-validation-1',
          expectedRevision: 0n,
          reason: 'Allow native validation',
        },
        {
          scope: create(HostAdminScopeSchema, {
            selector: {
              case: 'tenant',
              value: create(TenantScopeSchema, { tenantId: 'sdk05' }),
            },
          }),
          operators: [{ kind: 'FLEKTOR.DATA:VALIDATE' }],
        },
      );
      const registration = await host.register(
        Workflow.fromJSON({
          apiVersion: '1.0.0',
          workflow: { id: 'service-validation', entry: ['validate'] },
          nodes: [
            {
              id: 'validate',
              operation: 'FLEKTOR.DATA:VALIDATE',
              input: {
                schema: { type: 'integer' },
                value: '@event.value',
                mode: 'return',
              },
            },
            {
              id: 'finish',
              operation: 'core.end',
              input: { valid: '@node.validate.output.valid' },
            },
          ],
          edges: [{ from: 'validate', to: 'finish' }],
        }),
      );
      const valid = await host.run(registration, { value: 42 });
      const invalid = await host.run(registration, { value: 'forty-two' });
      expect(valid.output).toEqual({ valid: true });
      expect(invalid.output).toEqual({ valid: false });
    } finally {
      await host.close();
    }
  },
  30_000,
);

for (const isolation of ['in_process', 'process'] as const) {
  test.skipIf(!runServiceTests)(
    `service profile runs the native HTTP connector in ${isolation} mode`,
    async () => {
      const server = Bun.serve({
        hostname: '127.0.0.1',
        port: 0,
        fetch: () => Response.json({ score: 42 }),
      });
      const origin = `http://127.0.0.1:${server.port}`;
      let host: Awaited<ReturnType<typeof Flektor.create>> | undefined;
      try {
        host = await Flektor.create({
          scope: {
            organization: 'local',
            project: 'service-http',
            environment: 'test',
          },
          bootstrap: { profile: 'service' },
          isolation,
          egressOrigins: [origin],
          allowPrivateNetworks: true,
          connectorProfile: {
            contractVersion: '1.0.0',
            packages: [
              {
                packageId: 'flektor-http',
                namespace: 'flektor.http',
                version: '0.1.1',
                descriptorDigest:
                  'sha256:87bc2d43961b84ea25644f482deb4c7627048d19a8288269e0e1129f15fa28fc',
                kinds: ['FLEKTOR.HTTP:GRAPHQL', 'FLEKTOR.HTTP:REQUEST'],
              },
            ],
            bindings: [
              {
                capability: 'flektor.http.request.v1',
                provider: { id: 'flektor-provider-http', version: '0.1.1' },
                descriptorDigest:
                  'sha256:4e4187f7efdbf165d3a4db29ae805678fedfd1ce15a22d49c5a20a501b4256cb',
                requestSchemaDigest:
                  'sha256:62a368e4fc1fd3f2d23a3dd83b8221f90211b5237b43f82f1a71e79a7913dbf2',
                responseSchemaDigest:
                  'sha256:30fb5d295cd371785501dea873b4609d3db2ec44f23809aa133632745324922b',
              },
            ],
            permissions: ['network.egress'],
            allowEgress: true,
          },
        });
        const registration = await host.register(
          Workflow.fromJSON({
            apiVersion: '1.0.0',
            workflow: { id: 'service-http', entry: ['request'] },
            nodes: [
              {
                id: 'request',
                operation: 'FLEKTOR.HTTP:REQUEST',
                input: {
                  url: origin,
                  method: 'GET',
                  response: { mode: 'envelope' },
                },
              },
              {
                id: 'finish',
                operation: 'core.end',
                input: { score: '@node.request.output.body.score' },
              },
            ],
            edges: [{ from: 'request', to: 'finish' }],
          }),
        );
        const result = await host.run(registration, {});
        expect(result.status).toBe('succeeded');
        expect(result.output).toEqual({ score: 42 });
      } finally {
        try {
          await host?.close();
        } finally {
          server.stop(true);
        }
      }
    },
    30_000,
  );
}

const redisOrigin = process.env.SDK05_REDIS_ORIGIN;
if (runServiceTests && !redisOrigin) {
  console.info(
    'SKIP: Redis TLS fixture is not configured; run scripts/tests/run_service_profile_e2e.sh to exercise Redis.',
  );
}
test.skipIf(!runServiceTests || !redisOrigin)(
  'service profile reads and writes through the native Redis provider',
  async () => {
    const host = await Flektor.create({
      scope: {
        organization: 'local',
        project: 'service-cache',
        environment: 'test',
      },
      isolation: 'process',
      egressOrigins: [redisOrigin as string],
      allowPrivateNetworks: true,
      connectors: [
        {
          name: 'cache',
          settings: {
            bindings: {
              primary: {
                urlHandle: '@secret.SDK05_REDIS_URL',
                passwordHandle: '@secret.SDK05_REDIS_PASSWORD',
                rootCaHandle: '@secret.SDK05_REDIS_CA',
              },
            },
          },
        },
      ],
    });
    try {
      const registration = await host.register(
        Workflow.fromJSON({
          apiVersion: '1.0.0',
          workflow: { id: 'service-cache', entry: ['write'] },
          nodes: [
            {
              id: 'write',
              operation: 'FLEKTOR.CACHE:OPERATION',
              input: {
                operation: 'set',
                key: 'sdk05:service',
                value: { score: 42 },
                ttlMs: 60000,
              },
            },
            {
              id: 'read',
              operation: 'FLEKTOR.CACHE:OPERATION',
              input: {
                operation: 'get',
                key: 'sdk05:service',
              },
            },
            {
              id: 'finish',
              operation: 'core.end',
              input: { value: '@node.read.output.value' },
            },
          ],
          edges: [
            { from: 'write', to: 'read' },
            { from: 'read', to: 'finish' },
          ],
        }),
      );
      const result = await host.run(registration, {});
      expect(result.status).toBe('succeeded');
      expect(result.output).toEqual({ value: { score: 42 } });
    } finally {
      await host.close();
    }
  },
  30_000,
);

for (const includeRedis of [false, true]) {
  test.skipIf(!runServiceTests || (includeRedis && !redisOrigin))(
    `service profile combines HTTP, validation, decision, decimal, and OTLP ${includeRedis ? 'with Redis' : 'without Redis'}`,
    async () => {
      let reportSpan: (() => void) | undefined;
      const traceReceived = new Promise<void>((resolve) => {
        reportSpan = resolve;
      });
      const collector = Bun.serve({
        hostname: '127.0.0.1',
        port: 0,
        async fetch(request) {
          const body = await request.arrayBuffer();
          if (
            new URL(request.url).pathname === '/v1/traces' &&
            body.byteLength > 0
          )
            reportSpan?.();
          return new Response(null, { status: 200 });
        },
      });
      const server = Bun.serve({
        hostname: '127.0.0.1',
        port: 0,
        fetch: () => Response.json({ age: 25 }),
      });
      const origin = `http://127.0.0.1:${server.port}`;
      const reference = {
        id: 'service-decision',
        version: 1,
        digest:
          'sha256:a12b70fc2ad3bbec51abc64ef3489ceb2013aea4c946254bfb93a682a1eb81ef',
      };
      const payload = {
        format: 'flektor.decision-table/v1',
        hitPolicy: 'first',
        inputs: [{ name: 'age', type: 'integer' }],
        outputs: [{ name: 'tier', type: 'string' }],
        rules: [
          {
            id: 'adult',
            when: { age: { gte: 18 } },
            then: { tier: 'standard' },
          },
          {
            id: 'minor',
            when: { age: { lt: 18 } },
            then: { tier: 'restricted' },
          },
        ],
        default: { tier: 'unknown' },
      };
      let host: Awaited<ReturnType<typeof Flektor.create>> | undefined;
      try {
        host = await Flektor.create({
          scope: {
            organization: 'local',
            project: 'service-combined',
            environment: 'test',
          },
          bootstrap: { profile: 'service' },
          isolation: 'process',
          egressOrigins: includeRedis
            ? [origin, redisOrigin as string]
            : [origin],
          allowPrivateNetworks: true,
          observability: {
            spans: { enabled: true },
            otlp: {
              endpoint: `http://127.0.0.1:${collector.port}`,
              serviceName: 'sdk05-combined',
              signals: ['traces'],
            },
          },
          adapters: {
            ports: {
              assetResolverPort: { invoke: () => ({ reference, payload }) },
            },
          },
          connectorProfile: {
            contractVersion: includeRedis ? '1.1.0' : '1.0.0',
            packages: [
              ...(includeRedis
                ? [
                    {
                      packageId: 'flektor-cache',
                      namespace: 'flektor.cache',
                      version: '0.1.1',
                      descriptorDigest:
                        'sha256:7da29ed223341818f9daf36695fe264919cb63101c0caeedefafaac3c549b73c',
                      kinds: ['FLEKTOR.CACHE:OPERATION'],
                    },
                  ]
                : []),
              {
                packageId: 'flektor-http',
                namespace: 'flektor.http',
                version: '0.1.1',
                descriptorDigest:
                  'sha256:87bc2d43961b84ea25644f482deb4c7627048d19a8288269e0e1129f15fa28fc',
                kinds: ['FLEKTOR.HTTP:GRAPHQL', 'FLEKTOR.HTTP:REQUEST'],
              },
              {
                packageId: 'flektor-data-validation',
                namespace: 'flektor.data',
                version: '0.1.1',
                descriptorDigest:
                  'sha256:694945cbd5b283c6ec4bf186cc0fd30ae6b5ae0e0f573243c8ea14b7994a9557',
                kinds: ['FLEKTOR.DATA:VALIDATE'],
              },
              {
                packageId: 'flektor-decision-table',
                namespace: 'flektor.asset',
                version: '0.1.1',
                descriptorDigest:
                  'sha256:150effce5a8cd908e0ed6a63215623d40947be90308a39b5269988f3a0e01c05',
                kinds: ['FLEKTOR.ASSET:DECISION_TABLE'],
              },
            ],
            bindings: [
              ...(includeRedis
                ? [
                    {
                      capability: 'flektor.cache.operation.v1',
                      provider: {
                        id: 'flektor-provider-cache-redis',
                        version: '0.1.1',
                      },
                      descriptorDigest:
                        'sha256:b32527636fb1c0d30ad85e3a4fee2d2f226ad46dcfcc3d5afb7826cf5b7d1b0e',
                      requestSchemaDigest:
                        'sha256:79de01f62707a27ea9e3b8c6659b8df41daead993803617689af5fa13e33c0b7',
                      responseSchemaDigest:
                        'sha256:7fdbe152569f735b0b2b10e2f159c892a8010deb971f4f77c982de8d74250233',
                    },
                  ]
                : []),
              {
                capability: 'flektor.http.request.v1',
                provider: { id: 'flektor-provider-http', version: '0.1.1' },
                descriptorDigest:
                  'sha256:4e4187f7efdbf165d3a4db29ae805678fedfd1ce15a22d49c5a20a501b4256cb',
                requestSchemaDigest:
                  'sha256:62a368e4fc1fd3f2d23a3dd83b8221f90211b5237b43f82f1a71e79a7913dbf2',
                responseSchemaDigest:
                  'sha256:30fb5d295cd371785501dea873b4609d3db2ec44f23809aa133632745324922b',
              },
            ],
            permissions: [
              'network.egress',
              'schema.resolve',
              'asset.resolve',
              ...(includeRedis ? ['cache.read_write'] : []),
            ],
            ...(includeRedis
              ? {
                  providerSettings: {
                    'flektor-cache': {
                      bindings: {
                        primary: {
                          urlHandle: '@secret.SDK05_REDIS_URL',
                          passwordHandle: '@secret.SDK05_REDIS_PASSWORD',
                          rootCaHandle: '@secret.SDK05_REDIS_CA',
                        },
                      },
                    },
                  },
                }
              : {}),
            allowEgress: true,
          },
        });
        const registration = await host.register(
          Workflow.fromJSON({
            apiVersion: '1.0.0',
            workflow: { id: 'service-combined', entry: ['request'] },
            nodes: [
              {
                id: 'request',
                operation: 'FLEKTOR.HTTP:REQUEST',
                input: {
                  url: origin,
                  method: 'GET',
                  response: { mode: 'envelope' },
                },
              },
              {
                id: 'validate',
                operation: 'FLEKTOR.DATA:VALIDATE',
                input: {
                  schema: { type: 'integer' },
                  value: '@node.request.output.body.age',
                  mode: 'return',
                },
              },
              {
                id: 'decision',
                operation: 'FLEKTOR.ASSET:DECISION_TABLE',
                input: {
                  asset: reference,
                  values: { age: '@node.request.output.body.age' },
                },
              },
              ...(includeRedis
                ? [
                    {
                      id: 'write',
                      operation: 'FLEKTOR.CACHE:OPERATION',
                      input: {
                        operation: 'set',
                        key: 'sdk05:combined',
                        value: '@node.decision.output.output.tier',
                        ttlMs: 60000,
                      },
                    },
                    {
                      id: 'read',
                      operation: 'FLEKTOR.CACHE:OPERATION',
                      input: { operation: 'get', key: 'sdk05:combined' },
                    },
                  ]
                : []),
              {
                id: 'finish',
                operation: 'core.end',
                input: {
                  ...(includeRedis
                    ? { cachedTier: '@node.read.output.value' }
                    : {}),
                  valid: '@node.validate.output.valid',
                  tier: '@node.decision.output.output.tier',
                  amount: {
                    $decimal: {
                      formula: 'principal + fee',
                      vars: { principal: '1.15', fee: '0.35' },
                      as: 'string',
                    },
                  },
                },
              },
            ],
            edges: [
              { from: 'request', to: 'validate' },
              { from: 'validate', to: 'decision' },
              ...(includeRedis
                ? [
                    { from: 'decision', to: 'write' },
                    { from: 'write', to: 'read' },
                    { from: 'read', to: 'finish' },
                  ]
                : [{ from: 'decision', to: 'finish' }]),
            ],
          }),
        );
        const result = await host.run(registration, {});
        expect(result.status).toBe('succeeded');
        expect(result.output).toEqual({
          ...(includeRedis ? { cachedTier: 'standard' } : {}),
          valid: true,
          tier: 'standard',
          amount: '1.5',
        });
        await host.close();
        host = undefined;
        await Promise.race([
          traceReceived,
          new Promise<never>((_, reject) =>
            setTimeout(
              () => reject(new Error('OTLP trace was not received')),
              5_000,
            ),
          ),
        ]);
      } finally {
        await host?.close();
        server.stop();
        collector.stop();
      }
    },
    30_000,
  );
}

test.skipIf(!runServiceTests)(
  'service profile applies an authenticated tenant egress policy',
  async () => {
    const server = Bun.serve({
      hostname: '127.0.0.1',
      port: 0,
      fetch: () => Response.json({ score: 42 }),
    });
    const port = server.port;
    if (port === undefined) {
      server.stop();
      throw new Error('The test server has no bound port');
    }
    const origin = `http://127.0.0.1:${port}`;
    let host: Awaited<ReturnType<typeof Flektor.create>> | undefined;
    try {
      host = await Flektor.create({
        scope: {
          organization: 'sdk05-tenant',
          project: 'egress',
          environment: 'test',
        },
        bootstrap: { profile: 'service' },
        isolation: 'process',
        egressOrigins: [origin],
        allowPrivateNetworks: true,
        admin: {
          enabled: true,
          policy: {
            token: 'a'.repeat(64),
            roles: { host: 'host_administrator' },
          },
        },
        connectorProfile: {
          contractVersion: '1.0.0',
          packages: [
            {
              packageId: 'flektor-http',
              namespace: 'flektor.http',
              version: '0.1.1',
              descriptorDigest:
                'sha256:87bc2d43961b84ea25644f482deb4c7627048d19a8288269e0e1129f15fa28fc',
              kinds: ['FLEKTOR.HTTP:GRAPHQL', 'FLEKTOR.HTTP:REQUEST'],
            },
          ],
          bindings: [
            {
              capability: 'flektor.http.request.v1',
              provider: { id: 'flektor-provider-http', version: '0.1.1' },
              descriptorDigest:
                'sha256:4e4187f7efdbf165d3a4db29ae805678fedfd1ce15a22d49c5a20a501b4256cb',
              requestSchemaDigest:
                'sha256:62a368e4fc1fd3f2d23a3dd83b8221f90211b5237b43f82f1a71e79a7913dbf2',
              responseSchemaDigest:
                'sha256:30fb5d295cd371785501dea873b4609d3db2ec44f23809aa133632745324922b',
            },
          ],
          permissions: ['network.egress'],
          allowEgress: true,
        },
      });
      const admin = host.admin;
      if (admin === undefined)
        throw new Error('Host administration is disabled');
      const tenantScope = create(HostAdminScopeSchema, {
        selector: {
          case: 'tenant',
          value: create(TenantScopeSchema, { tenantId: 'sdk05-tenant' }),
        },
      });
      await admin.setTenantOperatorAllowSet(
        {
          commandId: 'service-http-operators',
          expectedRevision: 0n,
          reason: 'Allow native HTTP',
        },
        { scope: tenantScope, operators: [{ kind: 'FLEKTOR.HTTP:REQUEST' }] },
      );
      const registration = await host.register(
        Workflow.fromJSON({
          apiVersion: '1.0.0',
          workflow: { id: 'service-tenant-egress', entry: ['request'] },
          nodes: [
            {
              id: 'request',
              operation: 'FLEKTOR.HTTP:REQUEST',
              input: {
                url: origin,
                method: 'GET',
                response: { mode: 'envelope' },
              },
            },
            {
              id: 'finish',
              operation: 'core.end',
              input: { score: '@node.request.output.body.score' },
            },
          ],
          edges: [{ from: 'request', to: 'finish' }],
        }),
      );
      const configured = await host.run(registration, {});
      expect(configured.status).toBe('succeeded');
      expect(configured.output).toEqual({ score: 42 });
      await admin.applyEgressPolicy(
        {
          commandId: 'service-tenant-egress',
          expectedRevision: 0n,
          reason: 'Allow only another origin',
        },
        {
          allowedOrigins: [{ scheme: 'http', host: '127.0.0.1', port: 9 }],
          denyByDefault: true,
          allowPrivateNetworks: true,
          maxRedirects: 0,
          maxResponseBytes: 65536n,
          requestTimeoutMs: 5000n,
        },
        { scope: tenantScope },
      );
      const denied = await host.run(registration, {});
      expect(denied.status).toBe('failed');
    } finally {
      await host?.close();
      server.stop();
    }
  },
  30_000,
);
