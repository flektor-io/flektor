import { createHash } from 'node:crypto';
import { inflateRawSync } from 'node:zlib';
import {
  NATIVE_BRIDGE_ABI_MINOR,
  NATIVE_BRIDGE_ABI_VERSION,
  NATIVE_BRIDGE_CONTRACT_VERSION,
  NATIVE_BRIDGE_ID,
  processHostFileName,
  bridgeFailure,
  type NativeBridgeAsset,
} from './native-host-package.js';

export const MAX_RUNTIME_ASSET_BYTES = 512 * 1024 * 1024;

export function verifyAssetPayload(payload: Buffer, entry: NativeBridgeAsset): Buffer {
  if (payload.byteLength !== entry.bytes || createHash('sha256').update(payload).digest('hex') !== entry.sha256)
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor runtime archive does not match its manifest',
      undefined,
      'archive_invalid',
    );
  return payload;
}

export type ExtractedRuntimeAsset = {
  readonly library: Buffer;
  readonly processHost?: Buffer;
};

export function extractRuntimeZip(
  archive: Buffer,
  expected: NativeBridgeAsset,
): ExtractedRuntimeAsset {
  const files = new Map<string, Buffer>();
  let offset = 0;
  let sawCentralDirectory = false;
  while (offset + 4 <= archive.length) {
    const signature = archive.readUInt32LE(offset);
    if (signature === 0x02014b50 || signature === 0x06054b50) {
      sawCentralDirectory = true;
      break;
    }
    if (signature !== 0x04034b50 || offset + 30 > archive.length)
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor runtime archive has an invalid ZIP structure',
        undefined,
        'archive_invalid',
      );
    const flags = archive.readUInt16LE(offset + 6);
    const method = archive.readUInt16LE(offset + 8);
    const compressedBytes = archive.readUInt32LE(offset + 18);
    const uncompressedBytes = archive.readUInt32LE(offset + 22);
    const nameBytes = archive.readUInt16LE(offset + 26);
    const extraBytes = archive.readUInt16LE(offset + 28);
    if ((flags & 0x0009) !== 0 || (method !== 0 && method !== 8) || uncompressedBytes > MAX_RUNTIME_ASSET_BYTES)
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor runtime archive uses unsupported ZIP features',
        undefined,
        'archive_invalid',
      );
    const dataStart = offset + 30 + nameBytes + extraBytes;
    const dataEnd = dataStart + compressedBytes;
    if (dataEnd > archive.length)
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor runtime archive is truncated',
        undefined,
        'archive_invalid',
      );
    const name = archive.subarray(offset + 30, offset + 30 + nameBytes).toString('utf8');
    if (name.includes('/') || name.includes('\\') || name === '' || name === '..' || files.has(name))
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor runtime archive contains an unsafe path',
        undefined,
        'archive_invalid',
      );
    const compressed = archive.subarray(dataStart, dataEnd);
    let contents: Buffer;
    try {
      contents = method === 0 ? Buffer.from(compressed) : inflateRawSync(compressed);
    } catch (cause) {
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor runtime archive could not be decompressed',
        cause,
        'archive_invalid',
      );
    }
    if (contents.byteLength !== uncompressedBytes)
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor runtime archive entry length is invalid',
        undefined,
        'archive_invalid',
      );
    files.set(name, contents);
    offset = dataEnd;
  }
  const library = files.get(expected.library);
  const inner = files.get('bridge-manifest.json');
  const provenance = files.get('provenance.json');
  const notices = files.get('THIRD-PARTY-NOTICES.txt');
  const license = files.get('LICENSE');
  const artifactProcessHost = files.get(expected.artifactProcessHost);
  const expectedFiles = new Set([
    expected.library,
    expected.artifactProcessHost,
    'bridge-manifest.json',
    'provenance.json',
    'THIRD-PARTY-NOTICES.txt',
    'LICENSE',
  ]);
  if (
    !sawCentralDirectory ||
    library === undefined ||
    inner === undefined ||
    provenance === undefined ||
    notices === undefined ||
    license === undefined ||
    artifactProcessHost === undefined ||
    files.size !== expectedFiles.size ||
    [...files.keys()].some((name) => !expectedFiles.has(name))
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor runtime archive is missing required release metadata',
      undefined,
      'archive_invalid',
    );
  let identity: Record<string, unknown>;
  let provenanceIdentity: Record<string, unknown>;
  try {
    identity = JSON.parse(inner.toString('utf8')) as Record<string, unknown>;
    provenanceIdentity = JSON.parse(provenance.toString('utf8')) as Record<string, unknown>;
  } catch (cause) {
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor runtime identity or provenance manifest is invalid',
      cause,
      'identity_mismatch',
    );
  }
  if (
    identity.schemaVersion !== 6 ||
    identity.bridge !== NATIVE_BRIDGE_ID ||
    identity.target !== expected.target ||
    identity.profile !== expected.artifactProfile ||
    identity.artifactProfile !== expected.artifactProfile ||
    identity.sdkVersion !== expected.runtimeVersion ||
    identity.runtimeVersion !== expected.runtimeVersion ||
    identity.sourceRevision !== expected.sourceRevision ||
    identity.contractVersion !== NATIVE_BRIDGE_CONTRACT_VERSION ||
    identity.abiVersion !== NATIVE_BRIDGE_ABI_VERSION ||
    typeof identity.abiMinor !== 'number' ||
    identity.abiMinor < NATIVE_BRIDGE_ABI_MINOR ||
    identity.library !== expected.library ||
    identity.libraryBytes !== expected.libraryBytes ||
    identity.librarySha256 !== expected.librarySha256 ||
    identity.artifactProcessHost !== expected.artifactProcessHost ||
    identity.artifactProcessHostBytes !== expected.artifactProcessHostBytes ||
    identity.artifactProcessHostSha256 !== expected.artifactProcessHostSha256 ||
    identity.artifactProcessHostProtocol !== expected.artifactProcessHostProtocol ||
    identity.artifactProcessHostVersion !== expected.artifactProcessHostVersion ||
    JSON.stringify(identity.capabilities) !== JSON.stringify(expected.artifactCapabilities) ||
    JSON.stringify(identity.artifactCapabilities) !== JSON.stringify(expected.artifactCapabilities) ||
    provenanceIdentity.sourceRevision !== expected.sourceRevision ||
    provenanceIdentity.target !== expected.target ||
    provenanceIdentity.profile !== expected.artifactProfile
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor runtime identity does not match its release manifest',
      undefined,
      'identity_mismatch',
    );
  if (library.byteLength !== expected.libraryBytes || createHash('sha256').update(library).digest('hex') !== expected.librarySha256)
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor runtime library does not match its release manifest',
      undefined,
      'archive_invalid',
    );
  if (
    expected.artifactProcessHost !== processHostFileName(expected.target) ||
    artifactProcessHost.byteLength !== expected.artifactProcessHostBytes ||
    createHash('sha256').update(artifactProcessHost).digest('hex') !==
      expected.artifactProcessHostSha256
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'Flektor artifact process Host executable does not match its release manifest',
      undefined,
      'archive_invalid',
    );
  if (expected.processHost !== undefined) {
    if (
      expected.processHost !== processHostFileName(expected.target) ||
      expected.processHost !== expected.artifactProcessHost ||
      expected.processHostBytes !== expected.artifactProcessHostBytes ||
      expected.processHostSha256 !== expected.artifactProcessHostSha256 ||
      expected.processHostProtocol !== expected.artifactProcessHostProtocol ||
      expected.processHostVersion !== expected.artifactProcessHostVersion
    )
      throw bridgeFailure(
        'NATIVE_BRIDGE_LIBRARY_MISSING',
        'Flektor process Host executable does not match its release manifest',
        undefined,
        'archive_invalid',
      );
    return { library, processHost: artifactProcessHost };
  }
  return { library };
}
