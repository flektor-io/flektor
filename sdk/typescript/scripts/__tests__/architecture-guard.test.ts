import { describe, expect, it } from 'bun:test';
import { TypeScriptDependencyGuard } from '../architecture-guard.js';

describe('TypeScript dependency guard', () => {
  it('rejects runtime and NestJS imports from the client package', () => {
    // Arrange
    const packageNames = new Set(['client', 'contracts', 'runtime', 'nestjs']);
    const guard = new TypeScriptDependencyGuard(packageNames, {
      client: new Set(['contracts']),
    });
    const fixture = [
      "import type { RuntimeValue } from '@flektor-io/runtime';",
      "import { NestService } from '@flektor-io/nestjs';",
    ].join('\n');

    // Act
    const violations = guard.inspectSource(
      'client',
      'negative.fixture.ts',
      fixture,
    );

    // Assert
    expect(violations).toEqual([
      'client: runtime (negative.fixture.ts)',
      'client: nestjs (negative.fixture.ts)',
    ]);
  });
});
