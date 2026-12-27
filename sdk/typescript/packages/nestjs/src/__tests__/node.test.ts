import 'reflect-metadata';
import { describe, expect, it } from 'bun:test';
import { Test } from '@nestjs/testing';
import { FlektorModule } from '../index.js';
import { FlektorPortManager } from '../port-manager.js';
import { FLEKTOR_CLOCK } from '../tokens.js';

describe('flektor node modes', () => {
  it('registers remote infrastructure for a control node', async () => {
    const arrange = await Test.createTestingModule({
      imports: [
        FlektorModule.forNode({ role: 'control', execution: 'remote' }),
      ],
    }).compile();

    const act = {
      manager: arrange.get(FlektorPortManager),
    };

    expect(act.manager).toBeInstanceOf(FlektorPortManager);
    await arrange.close();
  });

  it('registers the remote worker port bridge infrastructure', async () => {
    const arrange = await Test.createTestingModule({
      imports: [FlektorModule.forNode({ role: 'worker', execution: 'remote' })],
    }).compile();

    const act = arrange.get(FlektorPortManager);

    expect(act).toBeInstanceOf(FlektorPortManager);
    await arrange.close();
  });

  it('accepts direct port instances in the common node binding map', async () => {
    const arrange = { now: () => Date.now() };
    const module = await Test.createTestingModule({
      imports: [
        FlektorModule.forNode({
          role: 'control',
          execution: 'remote',
          ports: { clock: arrange },
        }),
      ],
    }).compile();

    const act = module.get(FLEKTOR_CLOCK);

    expect(act).toBe(arrange);
    await module.close();
  });
});
