export class CodeVersionUnsupportedError extends Error {
  readonly code = 'CODE_VERSION_UNSUPPORTED';

  constructor(
    readonly details: {
      readonly changeId: string;
      readonly journaled: number;
      readonly minSupported: number;
      readonly maxSupported: number;
    },
  ) {
    super('Code workflow version is outside the supported range');
    this.name = 'CodeVersionUnsupportedError';
  }
}

export function validateCodeVersionRange(
  changeId: string,
  minSupported: number,
  maxSupported: number,
): void {
  if (
    typeof changeId !== 'string' ||
    changeId.trim().length === 0 ||
    changeId.trim() !== changeId ||
    new TextEncoder().encode(changeId).byteLength > 128
  )
    throw new TypeError(
      'Code version change ID must be 1–128 trimmed UTF-8 bytes',
    );
  if (
    !Number.isSafeInteger(minSupported) ||
    !Number.isSafeInteger(maxSupported) ||
    minSupported < 0 ||
    maxSupported > 0xffff_ffff ||
    minSupported > maxSupported
  )
    throw new RangeError(
      'Code version range must be an ordered pair of u32 values',
    );
}
