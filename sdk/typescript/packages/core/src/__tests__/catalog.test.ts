import { describe, expect, it } from 'bun:test';
import { OperationCatalog } from '../testing.js';

describe('operation catalog', () => {
  it('loads the seven core operations from the Rust catalog source', () => {
    const catalog = new OperationCatalog();
    expect(catalog.values()).toHaveLength(7);
    expect(catalog.get('core.delay')).toMatchObject({
      capabilities: ['timer'],
      inputSchema: { type: 'object' },
    });
  });

  it('produces a prefixed digest for its canonical payload', () => {
    const catalog = new OperationCatalog([
      { name: 'custom.operation', capabilities: ['network'] },
    ]);

    expect(catalog.toJSON()).toEqual({
      version: '1.0.0',
      operations: [
        {
          name: 'custom.operation',
          capabilities: ['network'],
          inputSchema: {},
          outputSchema: {},
          limits: {},
        },
      ],
      digest: catalog.digest(),
    });
    expect(catalog.digest()).toMatch(/^sha256:[0-9a-f]{64}$/);
  });
});
