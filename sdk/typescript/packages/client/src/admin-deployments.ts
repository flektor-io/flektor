import type { DeploymentBuild as WireDeploymentBuild } from '../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';
import type { HostDeploymentBuild } from './admin-models.js';
import { RpcClientError } from './transport.js';

export function deploymentBuildFromProto(
  value: WireDeploymentBuild,
): HostDeploymentBuild {
  const scope = value.productScope;
  if (
    scope === undefined ||
    !scope.organizationId.trim() ||
    !scope.projectId.trim() ||
    !scope.environment.trim() ||
    !value.deployment.trim() ||
    !value.buildId.trim() ||
    !value.contractDigest.trim() ||
    value.revision <= 0n
  ) {
    throw new RpcClientError(
      'ENGINE_INVALID_RESPONSE',
      'deployment build response is invalid',
    );
  }
  if (!['registered', 'ready', 'draining', 'retired'].includes(value.state)) {
    throw new RpcClientError(
      'ENGINE_INVALID_RESPONSE',
      'deployment build state is invalid',
    );
  }
  return {
    productScope: {
      organizationId: scope.organizationId,
      projectId: scope.projectId,
      environment: scope.environment,
    },
    deployment: value.deployment,
    buildId: value.buildId,
    contractDigest: value.contractDigest,
    capabilities: value.capabilities,
    workflows: value.workflows.map((workflow) => ({
      workflowId: workflow.workflowId,
      version: workflow.version,
      manifestDigest: workflow.manifestDigest,
    })),
    protocolMinMajor: value.protocolMinMajor,
    protocolMaxExclusiveMajor: value.protocolMaxExclusiveMajor,
    state: value.state as HostDeploymentBuild['state'],
    revision: value.revision,
    connectedWorkers: value.connectedWorkers,
    createdAt: value.createdAt,
    updatedAt: value.updatedAt,
  };
}
