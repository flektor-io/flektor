import {
  ABI_MAJOR,
  MAX_ENVELOPE_BYTES,
  MAX_ENVELOPE_COUNT,
  kindTag,
} from './abi-catalog.js';

export type EnvelopeKind =
  'unit' | 'bool' | 'i64' | 'f64' | 'utf8' | 'bytes' | 'json';

export type EnvelopeField = {
  readonly tag: number;
  readonly kind: EnvelopeKind;
  readonly value: boolean | number | string | Uint8Array | unknown;
};

export {
  ABI_MAJOR,
  MAX_ENVELOPE_BYTES,
  MAX_ENVELOPE_COUNT,
} from './abi-catalog.js';

const kinds: Record<EnvelopeKind, number> = {
  unit: kindTag('unit'),
  bool: kindTag('bool'),
  i64: kindTag('i64'),
  f64: kindTag('f64'),
  utf8: kindTag('utf8'),
  bytes: kindTag('bytes'),
  json: kindTag('json'),
};

export function encodeEnvelope(
  primitive: number,
  fields: readonly EnvelopeField[],
  maxEncodedBytes = MAX_ENVELOPE_BYTES,
): Uint8Array {
  if (!Number.isSafeInteger(maxEncodedBytes) || maxEncodedBytes < 0)
    throw new RangeError(
      'envelope byte limit must be a non-negative safe integer',
    );
  if (!Number.isInteger(primitive) || primitive < 0 || primitive > 0xffff)
    throw new RangeError('envelope primitive must fit in u16');
  if (fields.length > MAX_ENVELOPE_COUNT)
    throw new RangeError(`envelope field count exceeds ${MAX_ENVELOPE_COUNT}`);

  const encoded: Array<EnvelopeField & { payload: Uint8Array }> = [];
  let previousTag = -1;
  let size = 6;
  for (const field of fields) {
    if (!Number.isInteger(field.tag) || field.tag < 0 || field.tag > 0xffff)
      throw new RangeError('envelope field tags must fit in u16');
    if (field.tag <= previousTag)
      throw new RangeError('envelope field tags must be strictly increasing');
    previousTag = field.tag;
    let payload: Uint8Array;
    if (field.kind === 'utf8' || field.kind === 'json') {
      const text = textOf(field.kind, field.value);
      const minimumSize = size + 7 + text.length;
      if (!Number.isSafeInteger(minimumSize))
        throw new RangeError('envelope encoded size overflowed');
      if (minimumSize > maxEncodedBytes)
        throw new RangeError(
          `envelope encoded size exceeds ${maxEncodedBytes}`,
        );
      payload = new TextEncoder().encode(text);
    } else {
      payload = encodeValue(field.kind, field.value);
    }
    const nextSize = size + 7 + payload.length;
    if (!Number.isSafeInteger(nextSize))
      throw new RangeError('envelope encoded size overflowed');
    size = nextSize;
    if (size > maxEncodedBytes)
      throw new RangeError(`envelope encoded size exceeds ${maxEncodedBytes}`);
    encoded.push({ ...field, payload });
  }
  const output = new Uint8Array(size);
  const view = new DataView(output.buffer);
  view.setUint16(0, ABI_MAJOR, true);
  view.setUint16(2, primitive, true);
  view.setUint16(4, encoded.length, true);
  let offset = 6;
  for (const field of encoded) {
    view.setUint16(offset, field.tag, true);
    offset += 2;
    output[offset] = kinds[field.kind];
    offset += 1;
    view.setUint32(offset, field.payload.length, true);
    offset += 4;
    output.set(field.payload, offset);
    offset += field.payload.length;
  }
  return output;
}

function encodeValue(
  kind: EnvelopeKind,
  value: EnvelopeField['value'],
): Uint8Array {
  if (kind === 'unit') return new Uint8Array();
  if (kind === 'bool') return Uint8Array.of(value ? 1 : 0);
  if (kind === 'i64') {
    const normalized = normalizeI64(value);
    const bytes = new Uint8Array(8);
    new DataView(bytes.buffer).setBigInt64(0, normalized, true);
    return bytes;
  }
  if (kind === 'f64') {
    if (typeof value !== 'number' || !Number.isFinite(value))
      throw new TypeError('f64 envelope values must be finite numbers');
    const bytes = new Uint8Array(8);
    new DataView(bytes.buffer).setFloat64(0, value, true);
    return bytes;
  }
  if (kind === 'bytes') {
    if (!(value instanceof Uint8Array))
      throw new TypeError('bytes envelope values must be Uint8Array');
    return value;
  }
  const text = textOf(kind, value);
  return new TextEncoder().encode(text);
}

function textOf(kind: 'utf8' | 'json', value: EnvelopeField['value']): string {
  const text = kind === 'utf8' ? String(value) : JSON.stringify(value);
  if (text === undefined)
    throw new TypeError('json envelope values must be serializable');
  return text;
}

function normalizeI64(value: unknown): bigint {
  const minimum = -(1n << 63n);
  const maximum = (1n << 63n) - 1n;
  let normalized: bigint;
  if (typeof value === 'bigint') normalized = value;
  else if (typeof value === 'number') {
    if (!Number.isSafeInteger(value))
      throw new RangeError('i64 envelope values must be safe integers');
    normalized = BigInt(value);
  } else if (typeof value === 'string' && /^[+-]?\d+$/.test(value.trim())) {
    normalized = BigInt(value);
  } else {
    throw new TypeError(
      'i64 envelope values must be bigint, decimal string, or safe integer',
    );
  }
  if (normalized < minimum || normalized > maximum)
    throw new RangeError(
      'i64 envelope value is outside the signed 64-bit range',
    );
  return normalized;
}
