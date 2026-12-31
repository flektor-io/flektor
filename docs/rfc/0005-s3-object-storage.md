# RFC 0005: S3 object storage

- **Status:** Draft
- **Target:** 0.1.3
- **Depends on:** [RFC 0001](0001-adapter-exposure-model.md), the `artifacts` module

## Summary

Let a Host store blobs, artifacts, snapshots, and catalog payloads in S3-compatible storage.

## Current state

`hosting/src/objects_s3` has `S3Client`, `S3BlobStore` with `BlobUploadRelay`, `S3ArtifactStore` with
`S3ArtifactCleanupRelay`, `S3SnapshotStore`, and PostgreSQL catalogs for configuration, schemas,
assets, and runtime profiles. `S3ArchiveExporter` lives in `hosting/src/s3_archive.rs`. See
[S3 object storage](../../hosting/s3.md). The `flektor-s3` connector is separate.

## Configuration

```ts
objectStorage: {
  backend: 's3',
  endpoint: 'https://s3.us-east-1.amazonaws.com',
  region: 'us-east-1',
  bucket: 'flektor-payments',
  prefix: 'flektor/v1',
  addressing: 'virtualHosted',
  accessKey: secretRef('vault:s3/payments#accessKey'),
  secretKey: secretRef('vault:s3/payments#secretKey'),
  serverSideEncryption: 'AES256',
  components: ['blobs', 'artifacts', 'snapshots', 'catalogs'],
}
```

Limits and defaults are those of `S3Options`.

## Required adapter work

These are gaps in the adapter, not only in the wiring.

1. **Temporary credentials.** `S3CredentialHandles` has an access key and a secret key, with no
   session token. IAM roles for service accounts and EKS Pod Identity cannot be used. Add a session
   token and a credential provider that refreshes. This is required for AWS deployments that forbid
   long-lived keys.
2. **Encryption.** Only `AES256` exists. Add SSE-KMS with a key identifier.

## Composition

| Component | Port |
| --- | --- |
| `blobs` | `blob_store`, plus the upload relay as a resource |
| `artifacts` | `artifact_store`, plus the cleanup relay |
| `snapshots` | snapshot repository |
| `catalogs` | `config`, `schema_registry`, `asset_registry`, `runtime_profiles` |

All of them require the `artifacts` module, which today is marked as not connected. Connecting it is
part of this RFC: `HostStorageModule::is_connected` returns true, and both SDKs expose the artifact
operations that the port defines.

## Guarantees

PostgreSQL and S3 share no transaction. A blob is visible only after the relay verifies size and
SHA-256. Pending uploads survive restarts. Blobs are limited to 16 MiB and keep a recovery copy in
PostgreSQL until uploaded.

Removing `objectStorage` after data exists leaves references that cannot be read. The Host must
refuse to start in that case.

## Delivered scope

The `blobs`, `artifacts`, and `catalogs` components ship. `snapshots` does not: a Host has no port or
operation that writes snapshots, so the section rejects it.

## Archive

The Host composes `S3ArchiveExporter` from the `retention` and `artifacts` modules, the S3
artifacts, and the business audit ([RFC 0007](0007-business-audit.md)). Exports need
`retention.archive.enabled` and server-side encryption, and a Host that enables the archive without
all of its parts does not start.

The control service keeps `QueryArchive`, `GetArchivedExecution`, and `RestoreArchive`, and adds
`InvokeArchive` for export, purge, purge blockers, holds, and the scope policy. Both SDKs expose
these operations. An export names one execution: nothing selects eligible executions on a schedule.

The configured `AuthorizationPort` decides the archive requests. Without one, the scope grants of the
credentials decide. No built-in role has `retention.hold`, so the archive gives it to the grants of
`tenant_operator` and `host_administrator` and leaves the role catalog unchanged.

## Testing

The existing conformance suite, plus real S3 or MinIO, session-token expiry, KMS, lost PUT response,
multipart cleanup after a crash, TypeScript end to end, and the refusal to start without the store.

## Open questions

- Which components does the SDK expose first? This proposal ships all four.
- Is there conformance evidence for MinIO and other S3-compatible services, or only AWS?
