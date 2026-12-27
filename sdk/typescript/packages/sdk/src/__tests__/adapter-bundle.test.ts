import { describe, expect, it } from 'bun:test';
import {
  adapterCapabilities,
  flattenAdapterBundle,
} from '../adapter-bundle.js';

describe('adapter bundles', () => {
  it('flattens typed adapter families into the port names consumed by Rust', () => {
    const logSink = { emit: () => undefined };
    const adapters = flattenAdapterBundle({
      persistence: {
        executionStore: { remote: { endpoint: 'https://storage.example' } },
      },
      queue: {
        jobQueue: { remote: { endpoint: 'https://queue.example' } },
      },
      observability: { logSink },
      ports: { customPort: { invoke: (request) => request.operation } },
    });

    expect(adapters).toEqual({
      executionStore: { remote: { endpoint: 'https://storage.example' } },
      jobQueue: { remote: { endpoint: 'https://queue.example' } },
      logSink,
      customPort: { invoke: expect.any(Function) },
    });
  });

  it('rejects a port configured in more than one family', () => {
    // Arrange
    const bundle = {
      persistence: {
        executionStore: { remote: { endpoint: 'https://storage.example' } },
      },
      ports: {
        executionStore: { remote: { endpoint: 'https://other.example' } },
      },
    };

    // Act
    const flatten = () => flattenAdapterBundle(bundle);

    // Assert
    expect(flatten).toThrow(
      'adapter port executionStore is configured more than once',
    );
  });

  it('validates and preserves versioned adapter capabilities', () => {
    // Arrange
    const bundle = {
      capabilities: ['executionStore.atomic_commit.v1'],
    } as const;

    // Act
    const capabilities = adapterCapabilities(bundle);

    // Assert
    expect(capabilities).toEqual(['executionStore.atomic_commit.v1']);
    expect(() => adapterCapabilities({ capabilities: ['   '] })).toThrow(
      'adapter capability names must not be empty',
    );
    expect(() =>
      adapterCapabilities({ capabilities: ['same.v1', 'same.v1'] }),
    ).toThrow('adapter capability same.v1 is declared more than once');
  });
});
