import { Flektor, Workflow, preflight } from '@flektor-io/sdk';
import { TestSession } from '@flektor-io/sdk/testing';
import type { AuthoringDocument, JsonObject } from '@flektor-io/sdk';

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

type Fixture = {
  readonly scenarios: readonly Scenario[];
};

const emptyFeatureDecisionSnapshot = {
  schemaVersion: 1 as const,
  contextFingerprint:
    'sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a',
  resolvedAt: '1970-01-01T00:00:00Z',
  decisions: [],
  fingerprint:
    'sha256:524b084ddd237c33b2b5a303e240bc7bba3ec87edda842d3010935c7be5cd94a',
};

const fixturePath =
  process.env.FLEKTOR_CONFORMANCE_FIXTURE ??
  new URL(
    '../../../contracts/1.0.0/fixtures/sdk-playground.json',
    import.meta.url,
  ).pathname;
const fixture = (await Bun.file(fixturePath).json()) as Fixture;
const scenarios = new Map(
  fixture.scenarios.map((scenario) => [scenario.id, scenario]),
);
const valid = scenarios.get('sdk-graph-authoring');
const invalid = scenarios.get('sdk-graph-invalid');
const testSessionScenario = scenarios.get('sdk-test-session-terminal');
const remoteScenario = scenarios.get('sdk-remote-terminal');
if (!valid || !invalid || !testSessionScenario || !remoteScenario)
  throw new Error('fixture is missing playground scenarios');

const validReport = preflight(valid.document);
const invalidReport = preflight(invalid.document);
if (
  validReport.valid !== valid.expect.valid ||
  invalidReport.valid !== invalid.expect.valid
)
  throw new Error('preflight expectations do not match');

const workflow = Workflow.fromJSON(testSessionScenario.document);
const testSession = await TestSession.start();
let testStatus: string;
try {
  const registration = await testSession.register(workflow);
  const execution = await testSession.start(
    registration,
    testSessionScenario.input,
  );
  await testSession.runUntilIdle();
  const result = await execution.result();
  testStatus = result.status;
  if (
    testStatus !== testSessionScenario.expect.status ||
    result.workflowId !== testSessionScenario.expect.workflowId
  )
    throw new Error(
      `test session result mismatch: got ${testStatus}, fixture expects ${testSessionScenario.expect.status}`,
    );
} finally {
  await testSession.close();
}

const result: JsonObject = {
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
      id: 'sdk-test-session-terminal',
      mode: 'test-session',
      status: testStatus,
      inputEcho: testSessionScenario.input.requestId,
    },
  ],
};

const endpoint = process.env.FLEKTOR_CONFORMANCE_ENDPOINT;
if (endpoint) {
  const runtime = await Flektor.connect({
    scope: {
      organization: 'example-org',
      project: 'playground',
      environment: 'development',
    },
    endpoint,
    token: process.env.FLEKTOR_CONFORMANCE_TOKEN,
  });
  try {
    const remoteWorkflow = Workflow.fromJSON(remoteScenario.document);
    const registration = await runtime.register(remoteWorkflow);
    if (registration.workflowId !== remoteScenario.expect.workflowId)
      throw new Error(
        `remote workflow mismatch: got ${registration.workflowId}, want ${remoteScenario.expect.workflowId}`,
      );
    const remote = await runtime.run(registration, remoteScenario.input, {
      featureDecisionSnapshot: emptyFeatureDecisionSnapshot,
    });
    if (remote.status !== remoteScenario.expect.status)
      throw new Error(
        `remote status mismatch: got ${remote.status}, want ${remoteScenario.expect.status}`,
      );
    result.remote = {
      id: remoteScenario.id,
      mode: 'remote',
      workflow: registration.workflowId,
      status: remote.status,
      result: remote.output,
    };
  } finally {
    await runtime.close();
  }
}

console.log(JSON.stringify(result, null, 2));
