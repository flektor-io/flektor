import { describe, expect, test } from 'bun:test';
import declaredSdk from '../packages/sdk/package.json';
import { DependencyRange, RangeMatrix } from './check-dependency-ranges';

describe('DependencyRange', () => {
  test('selects the lowest declared boundary across supported ranges', () => {
    // Arrange
    const range = new DependencyRange('sample', '^2.4.0 || ~1.8.2');

    // Act
    const minimum = range.minimum();

    // Assert
    expect(minimum).toBe('1.8.2');
  });

  test('keeps exact and workspace dependency declarations unchanged', () => {
    // Arrange
    const exact = new DependencyRange('exact', '3.2.1');
    const workspace = new DependencyRange('workspace', 'workspace:*');

    // Act
    const exactMinimum = exact.minimum();
    const workspaceMinimum = workspace.minimum();

    // Assert
    expect(exactMinimum).toBeUndefined();
    expect(workspaceMinimum).toBeUndefined();
  });

  test('derives the floor of npm partial and wildcard ranges', () => {
    // Arrange
    const majorWildcard = new DependencyRange('major-wildcard', '1.x');
    const minorWildcard = new DependencyRange('minor-wildcard', '2.4.*');
    const partial = new DependencyRange('partial', '3.2');

    // Act
    const majorMinimum = majorWildcard.minimum();
    const minorMinimum = minorWildcard.minimum();
    const partialMinimum = partial.minimum();

    // Assert
    expect(majorMinimum).toBe('1.0.0');
    expect(minorMinimum).toBe('2.4.0');
    expect(partialMinimum).toBe('3.2.0');
  });
});

describe('RangeMatrix', () => {
  test('creates minimum and maximum manifest snapshots from repository declarations', () => {
    // Arrange
    const matrix = new RangeMatrix();
    const declared = declaredSdk.dependencies.koffi;

    // Act
    const minimum = matrix.minimumManifest();
    const maximum = matrix.maximumManifest();
    const sdkPath = 'packages/sdk/package.json';
    const minimumSdk = JSON.parse(minimum.get(sdkPath) ?? '{}') as {
      dependencies: Record<string, string>;
    };
    const maximumSdk = JSON.parse(maximum.get(sdkPath) ?? '{}') as {
      dependencies: Record<string, string>;
    };

    // Assert
    expect(minimumSdk.dependencies.koffi).toBe(
      new DependencyRange('koffi', declared).minimum(),
    );
    expect(maximumSdk.dependencies.koffi).toBe(declared);
    expect(minimum.size).toBe(maximum.size);
  });
});
