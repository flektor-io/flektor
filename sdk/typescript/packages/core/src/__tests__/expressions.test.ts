import { describe, expect, it } from 'bun:test';
import {
  expr,
  operatorCatalog,
  type Expression,
  type ValueExpr,
} from '../expressions.js';
import { refs } from '../references.js';

describe('expressions', () => {
  it('creates fixed-arity expressions through a stable namespace', () => {
    expect(expr.eq(refs.event('user.id'), 7)).toEqual({
      $eq: ['@event.user.id', 7],
    });
    expect(expr.toString(true)).toEqual({ $toString: [true] });
  });

  it('uses object forms for operators whose catalog shape is an object', () => {
    expect(expr.sort({ from: [{ rank: 2 }, { rank: 1 }], by: 'rank' })).toEqual(
      {
        $sort: { from: [{ rank: 2 }, { rank: 1 }], by: 'rank' },
      },
    );
    expect(expr.pick({ from: { id: 7 }, keys: ['id'] })).toEqual({
      $pick: { from: { id: 7 }, keys: ['id'] },
    });
    expect(expr.join({ items: ['a', 'b'], separator: '-' })).toEqual({
      $join: { items: ['a', 'b'], separator: '-' },
    });
  });

  it('builds weighted version choices with the shared expression contract shape', () => {
    expect(
      expr.weightedPick({
        value: refs.event('context.routingKey'),
        salt: 'policy-7',
        choices: [
          ['1.2.0', 80],
          ['1.3.0', 20],
        ],
      }),
    ).toEqual({
      $weightedPick: {
        value: '@event.context.routingKey',
        salt: 'policy-7',
        choices: [
          ['1.2.0', 80],
          ['1.3.0', 20],
        ],
      },
    });
  });

  it('keeps every generated builder form in parity with the Rust catalog example', () => {
    for (const descriptor of operatorCatalog) {
      const operator = descriptor.name.slice(1) as keyof typeof expr;
      const build = expr[operator] as unknown as (
        ...args: ValueExpr[]
      ) => Expression;
      const example = descriptor.example as Record<string, unknown>;
      const argument = example[descriptor.name];
      let generated: Expression;

      switch (descriptor.shape.kind) {
        case 'unary': {
          const unaryArgument = (argument as ValueExpr[])[0];
          if (unaryArgument === undefined)
            throw new Error(
              `Missing unary expression argument ${descriptor.name}`,
            );
          generated = build(unaryArgument);
          break;
        }
        case 'fixedArray':
          generated = build(...(argument as ValueExpr[]));
          break;
        case 'variadicArray':
          generated = build(...(argument as ValueExpr[]));
          break;
        case 'object':
        case 'aggregate':
        case 'formula':
          generated = build(argument as ValueExpr);
          break;
      }

      expect(generated).toEqual(descriptor.example as unknown as Expression);
    }
  });
});
