import { type Condition, condition } from './expressions.js';
import { type Reference, refs } from './references.js';

export class NodeHandle {
  readonly id: string;

  constructor(id: string) {
    this.id = id;
  }

  output(path?: string): Reference {
    return refs.node(this.id, path);
  }

  status(): Reference {
    return refs.nodeStatus(this.id);
  }

  error(path?: string): Reference {
    return refs.nodeError(this.id, path);
  }

  succeeded(): Condition {
    return condition.status(this.id, 'succeeded');
  }

  failed(): Condition {
    return condition.status(this.id, 'failed');
  }

  skipped(): Condition {
    return condition.status(this.id, 'skipped');
  }
}

export type NodeRef = string | { readonly id: string };

export function nodeId(value: NodeRef): string {
  return typeof value === 'string' ? value : value.id;
}
