import { afterAll, describe, expect, it } from 'bun:test';
import { fileURLToPath } from 'node:url';
import { Flektor, Workflow, preflight } from '../packages/sdk/src/index.js';
import { TestSession } from '../packages/sdk/src/testing.js';
import type {
  AuthoringDocument,
  JsonObject,
} from '../packages/sdk/src/index.js';

type Scenario = {
  readonly id: string;
  readonly document: AuthoringDocument;
  readonly input: JsonObject;
  readonly expect: {
    readonly workflowId?: string;
    readonly valid?: boolean;
    readonly status?: string;
  };
};
type Fixture = { readonly scenarios: readonly Scenario[] };

const fixturePath =
  process.env.FLEKTOR_CONFORMANCE_FIXTURE ??
  fileURLToPath(
    new URL(
      '../../../contracts/1.0.0/fixtures/sdk-playground.json',
      import.meta.url,
    ),
  );
const fixture = (await Bun.file(fixturePath).json()) as Fixture;
const scenarios = new Map(
  fixture.scenarios.map((scenario) => [scenario.id, scenario]),
);
const valid = scenarios.get('sdk-graph-authoring');
const invalid = scenarios.get('sdk-graph-invalid');
const testSessionScenario = scenarios.get('sdk-test-session-terminal');
const remoteScenario = scenarios.get('sdk-remote-terminal');
if (!valid || !invalid || !testSessionScenario || !remoteScenario)
  throw new Error('fixture is missing SDK conformance scenarios');

const validReport = preflight(valid.document);
const invalidReport = preflight(invalid.document);
if (
  validReport.valid !== valid.expect.valid ||
  invalidReport.valid !== invalid.expect.valid
)
  throw new Error('preflight expectations do not match');

const session = await TestSession.start();
const remoteEndpoint = process.env.FLEKTOR_CONFORMANCE_ENDPOINT;
const remote = remoteEndpoint
  ? await Flektor.connect({
      scope: {
        organization: 'example-org',
        project: 'playground',
        environment: 'development',
      },
      endpoint: remoteEndpoint,
      ...(process.env.FLEKTOR_CONFORMANCE_TOKEN === undefined
        ? {}
        : { token: process.env.FLEKTOR_CONFORMANCE_TOKEN }),
    })
  : undefined;
if (
  remote === undefined &&
  process.env.FLEKTOR_REQUIRE_REMOTE_CONFORMANCE === '1'
)
  throw new Error('FLEKTOR_CONFORMANCE_ENDPOINT is required');

describe('conformance:engine-backed-test-session', () => {
  it('runs the shared SDK workflow through the Rust runtime', async () => {
    // Arrange
    const workflow = Workflow.fromJSON(testSessionScenario.document);

    // Act
    const registration = await session.register(workflow);
    const execution = await session.start(
      registration,
      testSessionScenario.input,
    );
    await session.runUntilIdle();
    const result = await execution.result();

    // Assert
    expect(registration.workflowId).toBe(testSessionScenario.expect.workflowId);
    expect(result.workflowId).toBe(testSessionScenario.expect.workflowId);
    expect(result.status).toBe(testSessionScenario.expect.status);
    expect(result.trace).toBeDefined();
  });
});

if (remote !== undefined) {
  describe('conformance:remote-host', () => {
    it('preserves registration and terminal result', async () => {
      // Arrange
      const workflow = Workflow.fromJSON(remoteScenario.document);

      // Act
      const registration = await remote.register(workflow);
      const result = await remote.run(registration, remoteScenario.input);

      // Assert
      expect(registration.workflowId).toBe(remoteScenario.expect.workflowId);
      expect(result.status).toBe(remoteScenario.expect.status);
    });
  });
}

afterAll(async () => {
  await Promise.all([session.close(), remote?.close()]);
});

console.log(
  JSON.stringify(
    {
      language: 'typescript',
      scenarios: [
        {
          id: 'sdk-graph-authoring',
          mode: 'authoring',
          valid: validReport.valid,
          workflow: valid.document.workflow.id,
        },
        {
          id: 'sdk-graph-invalid',
          mode: 'authoring',
          valid: invalidReport.valid,
          diagnostics: invalidReport.diagnostics.length,
        },
        {
          id: testSessionScenario.id,
          mode: 'test-session',
          status: testSessionScenario.expect.status,
        },
      ],
    },
    null,
    2,
  ),
);
