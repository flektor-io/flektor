import { readFileSync } from 'node:fs';
import { describe, expect, test } from 'bun:test';
import {
  ADMIN_PERMISSIONS,
  ADMIN_ROLES,
  ADMIN_ROLE_PERMISSIONS,
  HOST_ADMIN_OPERATIONS,
} from '../index.js';

describe('Host Admin catalog', () => {
  test('publishes the versioned permission and operation set', () => {
    // Arrange

    // Act
    const permissionCount = ADMIN_PERMISSIONS.length;
    const drain = HOST_ADMIN_OPERATIONS.find(
      (operation) => operation.name === 'host.drain',
    );
    const quarantineReprocess = HOST_ADMIN_OPERATIONS.find(
      (operation) => operation.name === 'host.ingress.quarantine.reprocess',
    );

    // Assert
    expect(permissionCount).toBe(25);
    expect(drain?.permission).toBe('host.drain');
    expect(drain?.rollback).toBe('resume_admission');
    expect(quarantineReprocess?.permission).toBe('ingress.reprocess');
    expect(quarantineReprocess?.auditPolicy).toBe('required');
    expect(
      HOST_ADMIN_OPERATIONS.some(
        (operation) => operation.name === 'host.deployment.build.set_state',
      ),
    ).toBe(true);
    expect(HOST_ADMIN_OPERATIONS).toHaveLength(34);
  });

  test('exports the fixed roles and permission mapping from the client entry point', () => {
    // Arrange

    // Act

    // Assert
    expect(ADMIN_ROLES).toEqual([
      'workflow_user',
      'tenant_operator',
      'migration_operator',
      'host_administrator',
    ]);
    expect(ADMIN_ROLE_PERMISSIONS.migration_operator).toEqual([
      'execution.migrate.apply',
      'execution.migrate.plan',
      'execution.migrate.read',
      'execution.repin',
    ]);
    expect(ADMIN_ROLE_PERMISSIONS.tenant_operator).toEqual([
      'host.status.read',
      'host.admission.control',
      'registry.tag.move',
      'registry.version.disable',
      'ingress.reprocess',
      'deployment.read',
      'deployment.rollout',
    ]);
  });

  test('tenant operator permissions match the shared conformance fixture', () => {
    const fixture = JSON.parse(
      readFileSync(
        new URL(
          '../../../../../../contracts/1.0.0/fixtures/tenant-admin-role-conformance.json',
          import.meta.url,
        ),
        'utf8',
      ),
    ) as {
      role: 'tenant_operator';
      allowed: { tenant: string[]; workflow: string[] };
      denied: { tenant: string[]; host: string[] };
    };
    const permissions = ADMIN_ROLE_PERMISSIONS[fixture.role];

    expect(permissions).toEqual(
      expect.arrayContaining([
        ...fixture.allowed.tenant,
        ...fixture.allowed.workflow,
      ]),
    );
    expect(permissions).not.toEqual(
      expect.arrayContaining(fixture.denied.tenant),
    );
  });
});
