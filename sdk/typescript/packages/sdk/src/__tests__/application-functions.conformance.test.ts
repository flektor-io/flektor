import { expect, test } from 'bun:test';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import {
  compileDefinition,
  runToCompletion,
} from '../../../kernel/dist/index.js';
import { Flektor, Workflow } from '../index.js';

type JsonValue =
  null | boolean | number | string | JsonValue[] | { [key: string]: JsonValue };

type ApplicationFunctionCase = {
  id: string;
  document: JsonValue;
  input: { [key: string]: JsonValue };
  expected: { status: string; output: JsonValue };
};

const conformanceCases = JSON.parse(
  readFileSync(
    new URL(
      '../../../../../../contracts/1.0.0/fixtures/kernel/kernel-v1.json',
      import.meta.url,
    ),
    'utf8',
  ),
) as { sharedCases: ApplicationFunctionCase[] };
const applicationFunctionCase = conformanceCases.sharedCases.find(
  (fixture) => fixture.id === 'application-function-01',
);
if (applicationFunctionCase === undefined)
  throw new Error('Shared application-function conformance case is missing');

for (const isolation of ['in_process', 'process'] as const) {
  test(`matches the shared $call case in the ${isolation} managed Host`, async () => {
    const fixtureDocument = applicationFunctionCase.document as {
      api_version: string;
      workflow: {
        id: string;
        entry: string[];
        response_node: string;
      };
      nodes: Array<{ id: string; operation: string; input: unknown }>;
      functions: Array<{ name: string; version: string; args: number }>;
    };
    const hostDocument = {
      apiVersion: fixtureDocument.api_version,
      workflow: {
        id: fixtureDocument.workflow.id,
        entry: fixtureDocument.workflow.entry,
        responseNode: fixtureDocument.workflow.response_node,
      },
      nodes: fixtureDocument.nodes.map((node) => ({
        ...node,
        operation:
          node.operation === 'mapping' ? 'core.mapping' : node.operation,
      })),
      functions: fixtureDocument.functions,
    };
    const scope = {
      organization: `expr05-${randomUUID()}`,
      project: `function-conformance-${isolation}`,
      environment: 'test',
    };
    let functionCalls = 0;
    const applicationFunction = (value: unknown) => {
      if (typeof value !== 'number')
        throw new TypeError('app.double expects a number');
      functionCalls += 1;
      return value * 2;
    };
    const workflow = Workflow.fromJSON(hostDocument as never);
    const kernelDefinition = await compileDefinition(
      applicationFunctionCase.document,
      {
        operators: [],
        functions: {
          'app.double': {
            version: '1',
            args: 1,
            fn: applicationFunction,
          },
        },
      },
    );
    const host = await Flektor.create({
      scope,
      isolation,
      worker: { concurrency: 1 },
    });

    try {
      host.functions.register({
        name: 'app.double',
        version: '1',
        args: 1,
        fn: applicationFunction,
      });
      const registration = await host.register(workflow);
      const hostResult = await host.run(
        registration,
        applicationFunctionCase.input,
      );
      const kernelResult = await runToCompletion(
        kernelDefinition,
        applicationFunctionCase.input,
        {
          executionId: `expr05-kernel-${randomUUID()}`,
          now: new Date('2026-12-12T00:00:00.000Z'),
        },
      );

      if (hostResult.status !== applicationFunctionCase.expected.status)
        throw new Error(
          `Managed Host result after ${functionCalls} function calls: ${JSON.stringify(hostResult)}`,
        );
      expect(hostResult.output).toEqual(
        applicationFunctionCase.expected.output,
      );
      expect(kernelResult).toMatchObject({
        type: 'completed',
        status: applicationFunctionCase.expected.status,
        output: applicationFunctionCase.expected.output,
      });
      if (kernelResult.type !== 'completed')
        throw new Error(
          'Kernel application-function conformance did not complete',
        );
      expect(hostResult.output).toEqual(kernelResult.output);
      expect(functionCalls).toBe(2);
    } finally {
      kernelDefinition.dispose();
      await host.close();
    }
  });
}
