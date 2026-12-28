import descriptor from '../.generated/contracts/sdk-abi.json' with {
  type: 'json',
};

type AbiDescriptor = {
  readonly envelope: {
    readonly abiMajor: number;
    readonly maxFields: number;
    readonly kinds: Record<string, number>;
  };
  readonly notifyFields: readonly {
    readonly tag: number;
    readonly name: string;
  }[];
  readonly primitives: readonly {
    readonly id: number;
    readonly name: string;
    readonly fields: readonly { readonly tag: number; readonly name: string }[];
  }[];
};

const abi = descriptor as AbiDescriptor;
const primitives = new Map(
  abi.primitives.map((primitive) => [primitive.name, primitive]),
);

export const ABI_MAJOR = abi.envelope.abiMajor;
export const MAX_ENVELOPE_COUNT = abi.envelope.maxFields;
export const MAX_ENVELOPE_BYTES = 2 * 1024 * 1024;

export function primitiveId(name: string): number {
  const primitive = primitives.get(name);
  if (!primitive) throw new Error(`Unknown SDK ABI primitive: ${name}`);
  return primitive.id;
}

export function fieldTag(primitiveName: string, fieldName: string): number {
  const primitive = primitives.get(primitiveName);
  const field = primitive?.fields.find(
    (candidate) => candidate.name === fieldName,
  );
  if (!field)
    throw new Error(`Unknown SDK ABI field: ${primitiveName}.${fieldName}`);
  return field.tag;
}

export function notifyFieldTag(fieldName: string): number {
  const field = abi.notifyFields.find(
    (candidate) => candidate.name === fieldName,
  );
  if (!field)
    throw new Error(`Unknown SDK ABI notification field: ${fieldName}`);
  return field.tag;
}

export function kindTag(kind: string): number {
  const tag = abi.envelope.kinds[kind];
  if (tag === undefined) throw new Error(`Unknown SDK ABI kind: ${kind}`);
  return tag;
}
