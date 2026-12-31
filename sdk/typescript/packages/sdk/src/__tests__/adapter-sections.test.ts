import { describe, expect, test } from 'bun:test';
import {
  requireAdapterCapabilities,
  selectedAdapterSections,
  usesAdapterSections,
} from '../adapter-sections.js';

describe('Host adapter sections', () => {
  test('omits absent and empty sections', () => {
    // Arrange
    const options = { eventSources: [] };

    // Act
    const selected = selectedAdapterSections(options);

    // Assert
    expect(selected).toEqual({});
    expect(usesAdapterSections(options)).toBe(false);
  });

  test('names the capability that the runtime lacks', () => {
    // Arrange
    const options = {
      coordination: {
        backend: 'redis' as const,
        endpoint: 'rediss://redis:6379/0',
        namespace: 'payments',
      },
    };

    // Act
    const check = () => requireAdapterCapabilities(options, ['graph']);

    // Assert
    expect(check).toThrow('adapter-redis');
  });

  test('accepts a section that the runtime declares', () => {
    // Arrange
    const options = {
      coordination: {
        backend: 'redis' as const,
        endpoint: 'rediss://redis:6379/0',
        namespace: 'payments',
      },
    };

    // Act
    const check = () => requireAdapterCapabilities(options, ['adapter-redis']);

    // Assert
    expect(check).not.toThrow();
  });

  test('requires the OIDC capability for the identity section', () => {
    // Arrange
    const options = {
      identity: {
        issuer: 'https://issuer.example',
        jwksUrl: 'https://issuer.example/jwks.json',
      },
    };

    // Act
    const check = () => requireAdapterCapabilities(options, ['graph']);

    // Assert
    expect(check).toThrow('adapter-oidc');
  });
});
