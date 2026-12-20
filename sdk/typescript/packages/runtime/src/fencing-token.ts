const MAX_FENCING_TOKEN = (1n << 64n) - 1n;

/** Returns the next decimal u64 fence expected by the Rust PortBridge contract. */
export function nextFencingToken(
  current: string | undefined,
  requested: string | null | undefined,
): string {
  const currentValue = parseStoredToken(current);
  const requestedValue = parseRequestedToken(requested);
  const previous =
    currentValue > requestedValue ? currentValue : requestedValue;
  if (previous === MAX_FENCING_TOKEN)
    throw new RangeError('node claim fencing token is exhausted');
  return (previous + 1n).toString();
}

function parseStoredToken(value: string | undefined): bigint {
  if (value === undefined || !/^\d+$/.test(value)) return 0n;
  const token = BigInt(value);
  return token <= MAX_FENCING_TOKEN ? token : 0n;
}

function parseRequestedToken(value: string | null | undefined): bigint {
  if (value === undefined || value === null) return 0n;
  if (!/^\d+$/.test(value))
    throw new TypeError(
      'node claim fencing token must be an unsigned decimal integer',
    );
  const token = BigInt(value);
  if (token > MAX_FENCING_TOKEN)
    throw new RangeError('node claim fencing token exceeds u64');
  return token;
}
