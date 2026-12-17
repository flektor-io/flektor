import 'reflect-metadata';
import { describe, expect, it } from 'bun:test';
import { FlektorControlClient, MemoryTransport } from '@flektor-io/client';
import { Workflow as GraphWorkflow } from '@flektor-io/core/testing';
import { Signal, Workflow } from '../decorators.js';
import { FlektorDiscoveryService } from '../discovery.js';
import { FlektorRegistry } from '../registry.js';

describe('nestjs registry', () => {
  it('rejects duplicate workflow identities', () => {
    const registry = new FlektorRegistry();
    const metadata = {
      workflows: [
        { id: 'demo', version: '1', type: 'code', target: class Demo {} },
      ],
      activities: [],
      operators: [],
      signals: [],
      queries: [],
      updates: [],
    } as never;
    registry.register(metadata);
    expect(() => registry.register(metadata)).toThrow(
      'Duplicate Flektor registration',
    );
  });

  it('discovers decorated workflows and handlers', () => {
    @Workflow({ id: 'decorated', version: '2.0.0' })
    class DecoratedWorkflow {
      definition() {
        return {
          apiVersion: '1.0.0',
          workflow: { id: 'decorated', entry: ['finish'] },
          nodes: [
            { id: 'finish', operation: 'core.end', input: { kind: 'none' } },
          ],
        };
      }

      @Signal('refresh')
      refresh(): void {}
    }

    const metadata = new FlektorDiscoveryService().scan([DecoratedWorkflow]);
    expect(metadata.workflows[0]).toMatchObject({
      id: 'decorated',
      version: '2.0.0',
      type: 'graph',
    });
    expect(metadata.signals[0]).toMatchObject({
      method: 'refresh',
      name: 'refresh',
    });
  });

  it('syncs graph and code registrations explicitly', async () => {
    const workflow = GraphWorkflow.create('graph').entry('finish');
    workflow.node('finish', 'core.end').input({ kind: 'none' });
    const transport = new MemoryTransport()
      .handle(
        '/flektor.control.v1.ControlService/RegisterGraphWorkflow',
        () => ({ digest: 'sha256:graph' }),
      )
      .handle(
        '/flektor.code.v1.CodeService/RegisterWorkflow',
        () => ({ digest: 'sha256:code' }),
      );
    const registry = new FlektorRegistry().register({
      workflows: [
        {
          id: 'graph',
          version: '1.0.0',
          type: 'graph',
          definition: () => workflow.toJSON(),
          target: class Graph {},
        },
        {
          id: 'code',
          version: '1.0.0',
          type: 'code',
          run: () => null,
          target: class Code {},
        },
      ],
      activities: [],
      operators: [],
      signals: [],
      queries: [],
      updates: [],
    });

    await registry.sync(new FlektorControlClient(transport), {
      scope: {
        organization: 'test-org',
        project: 'test-project',
        environment: 'test',
      },
    });
    expect(transport.calls).toHaveLength(2);
    expect(transport.calls.map((call) => call.path)).toEqual([
      '/flektor.control.v1.ControlService/RegisterGraphWorkflow',
      '/flektor.code.v1.CodeService/RegisterWorkflow',
    ]);
  });
});
