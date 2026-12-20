import { createHash } from 'node:crypto';
import { brotliDecompressSync } from 'node:zlib';
import {
  NATIVE_BRIDGE_ABI_MINOR,
  NATIVE_BRIDGE_ABI_VERSION,
  NATIVE_BRIDGE_ARCHIVE_MANIFEST_SCHEMA_VERSION,
  NATIVE_BRIDGE_CONTRACT_VERSION,
  NATIVE_BRIDGE_ID,
  bridgeFailure,
  processHostFileName,
  type NativeBridgeAsset,
  type NativeCompressedPayloadFile,
  type NativePayloadFile,
} from './native-host-package.js';

export const MAX_RUNTIME_ASSET_BYTES = 512 * 1024 * 1024;
const MAX_RUNTIME_METADATA_BYTES = 64 * 1024;

export type NativePayloadContents = {
  readonly library: Buffer;
  readonly processHost: Buffer;
  readonly bridgeManifest: Buffer;
  readonly provenance: Buffer;
};

export type ExtractedRuntimePayload = {
  readonly library: Buffer;
  readonly processHost?: Buffer;
};

export function extractRuntimePayload(
  contents: NativePayloadContents,
  expected: NativeBridgeAsset,
): ExtractedRuntimePayload {
  const library = decompressPayloadFile(
    contents.library,
    expected.payload.library,
  );
  const processHost = decompressPayloadFile(
    contents.processHost,
    expected.payload.processHost,
  );
  verifyMetadataFile(contents.bridgeManifest, expected.payload.bridgeManifest);
  verifyMetadataFile(contents.provenance, expected.payload.provenance);
  verifyPayloadIdentity(contents.bridgeManifest, contents.provenance, expected);
  return {
    library,
    ...(expected.processHost === undefined ? {} : { processHost }),
  };
}

function decompressPayloadFile(
  compressed: Buffer,
  descriptor: NativeCompressedPayloadFile,
): Buffer {
  if (
    compressed.byteLength > MAX_RUNTIME_ASSET_BYTES ||
    descriptor.bytes > MAX_RUNTIME_ASSET_BYTES ||
    compressed.byteLength !== descriptor.bytes ||
    createHash('sha256').update(compressed).digest('hex') !== descriptor.sha256
  )
    throw payloadFailure(
      'compressed Flektor runtime payload does not match its manifest',
    );
  if (
    !Number.isSafeInteger(descriptor.uncompressedBytes) ||
    descriptor.uncompressedBytes <= 0 ||
    descriptor.uncompressedBytes > MAX_RUNTIME_ASSET_BYTES
  )
    throw payloadFailure(
      'Flektor runtime payload exceeds its decompression limit',
    );
  let output: Buffer;
  try {
    output = brotliDecompressSync(compressed, {
      maxOutputLength: descriptor.uncompressedBytes,
    });
  } catch (cause) {
    throw payloadFailure(
      'Flektor runtime payload could not be decompressed',
      cause,
    );
  }
  if (
    output.byteLength !== descriptor.uncompressedBytes ||
    createHash('sha256').update(output).digest('hex') !==
      descriptor.uncompressedSha256
  )
    throw payloadFailure(
      'uncompressed Flektor runtime payload does not match its manifest',
    );
  return output;
}

function verifyMetadataFile(
  contents: Buffer,
  descriptor: NativePayloadFile,
): void {
  if (
    contents.byteLength === 0 ||
    contents.byteLength > MAX_RUNTIME_METADATA_BYTES ||
    contents.byteLength !== descriptor.bytes ||
    createHash('sha256').update(contents).digest('hex') !== descriptor.sha256
  )
    throw payloadFailure(
      'Flektor runtime metadata does not match its manifest',
    );
}

function verifyPayloadIdentity(
  bridgeManifest: Buffer,
  provenance: Buffer,
  expected: NativeBridgeAsset,
): void {
  let identity: Record<string, unknown>;
  let provenanceIdentity: Record<string, unknown>;
  try {
    identity = JSON.parse(bridgeManifest.toString('utf8')) as Record<
      string,
      unknown
    >;
    provenanceIdentity = JSON.parse(provenance.toString('utf8')) as Record<
      string,
      unknown
    >;
  } catch (cause) {
    throw identityFailure(
      'Flektor runtime identity or provenance is invalid',
      cause,
    );
  }
  if (
    identity.schemaVersion !== NATIVE_BRIDGE_ARCHIVE_MANIFEST_SCHEMA_VERSION ||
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
    identity.artifactProcessHostProtocol !==
      expected.artifactProcessHostProtocol ||
    identity.artifactProcessHostVersion !==
      expected.artifactProcessHostVersion ||
    JSON.stringify(identity.capabilities) !==
      JSON.stringify(expected.artifactCapabilities) ||
    JSON.stringify(identity.artifactCapabilities) !==
      JSON.stringify(expected.artifactCapabilities) ||
    provenanceIdentity.sourceRevision !== expected.sourceRevision ||
    provenanceIdentity.target !== expected.target ||
    provenanceIdentity.profile !== expected.artifactProfile
  )
    throw identityFailure(
      'Flektor runtime identity does not match its package manifest',
    );
  if (
    expected.artifactProcessHost !== processHostFileName(expected.target) ||
    (expected.processHost !== undefined &&
      (expected.processHost !== processHostFileName(expected.target) ||
        expected.processHost !== expected.artifactProcessHost ||
        expected.processHostBytes !== expected.artifactProcessHostBytes ||
        expected.processHostSha256 !== expected.artifactProcessHostSha256 ||
        expected.processHostProtocol !== expected.artifactProcessHostProtocol ||
        expected.processHostVersion !== expected.artifactProcessHostVersion))
  )
    throw identityFailure(
      'Flektor process Host identity does not match its package manifest',
    );
}

function payloadFailure(message: string, cause?: unknown) {
  return bridgeFailure(
    'NATIVE_BRIDGE_LIBRARY_MISSING',
    message,
    cause,
    'payload_invalid',
  );
}

function identityFailure(message: string, cause?: unknown) {
  return bridgeFailure(
    'NATIVE_BRIDGE_LIBRARY_MISSING',
    message,
    cause,
    'identity_mismatch',
  );
}
