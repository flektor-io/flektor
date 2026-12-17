import { create } from '@bufbuild/protobuf';
import {
  HostAdminScopeSchema,
  HostScopeSchema,
  type HostAdminScope,
} from '../.generated/proto/contracts/1.0.0/proto/flektor_admin_v1_pb.js';

export function hostAdminScope(): HostAdminScope {
  return create(HostAdminScopeSchema, {
    selector: { case: 'host', value: create(HostScopeSchema) },
  });
}
