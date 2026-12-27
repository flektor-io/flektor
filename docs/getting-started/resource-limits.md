# Requested and effective resource limits

The managed Host does not always use the limit that you request. Each nested limit is capped by its
parent before use. A larger child value is accepted and has no effect. Some other combinations are
rejected. This page shows both cases.

## Where to set limits

The same options exist in both SDKs. TypeScript and serialized values use camel case, and the Rust
`LimitSet` fields use snake case. For example, `stateValueBytes` is the `state_value_bytes` field.
The Rust SDK does not export the type of the `mode` field, so the Rust example builds the set from
serialized names.

| Profile | Where |
| --- | --- |
| TypeScript, local managed Host | `limits` in `Flektor.create` |
| Rust, `runtime` or `server` | `LimitOptions::with_limits` in `HostOptions` |
| Validate only, remote client | Not available. The Host that runs the workflow owns its limits |

```typescript
import { Flektor } from '@flektor-io/sdk';

const app = await Flektor.create({
  scope: { organization: 'acme', project: 'quickstart', environment: 'development' },
  limits: { transportBytes: 5000, viewBytes: 5000, stateBytes: 5000, stateValueBytes: 5000, mode: 'enforce' },
});
await app.close();
```

```rust,no_run
use std::error::Error;

use flektor_sdk::client::{HostOptions, LimitOptions};
use flektor_sdk::host::LimitSet;
use flektor_sdk::{Flektor, Scope};
use serde_json::{from_value, json};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let limits: LimitSet = from_value(json!({
        "transportBytes": 5000,
        "viewBytes": 5000,
        "stateBytes": 5000,
        "stateValueBytes": 5000,
        "mode": "enforce",
    }))?;
    let options = HostOptions::builder()
        .limits(LimitOptions::default().with_limits(Some(limits)))
        .build()?;
    let app = Flektor::builder(Scope::new("acme", "quickstart", "development"))
        .options(options)
        .build()
        .await?;
    app.close().await?;
    Ok(())
}
```

**Limits are enforced unless you select `observe`.** This applies to an omitted `limits` object, to
an object without `mode` and to a Rust value built from `LimitSet::default()`. With
`mode: 'observe'`, most execution size and count violations are measured and are not rejected. Some
checks on the request payload, such as `maxArrayItems`, still reject it. Capping and validation apply
in both modes.

## A child cannot exceed its parent

Here the parent is a 1,000-byte `transportBytes`, and each child asks for 5,000 bytes. The values are
small so that the effect is easy to see.

<!-- example: clamped -->
```json
{
  "requested": {
    "transportBytes": 1000,
    "viewBytes": 5000,
    "stateBytes": 5000,
    "stateValueBytes": 5000
  },
  "effective": {
    "transportBytes": 1000,
    "viewBytes": 1000,
    "stateBytes": 1000,
    "stateValueBytes": 1000
  }
}
```

| Requested value | Controlling parent | Effective result | Remedy |
| --- | --- | --- | --- |
| `viewBytes`: 5000 | `transportBytes`: 1000 | 1000 | Raise `transportBytes` |
| `stateBytes`: 5000 | `viewBytes`: 1000 | 1000 | Raise `viewBytes` and its parent |
| `stateValueBytes`: 5000 | `stateBytes`: 1000 | 1000 | Raise `stateBytes` and its parents |

Raising only `stateValueBytes`, for example to 9000, changes nothing. Raise the whole chain:

<!-- example: raised -->
```json
{
  "requested": {
    "transportBytes": 5000,
    "viewBytes": 5000,
    "stateBytes": 5000,
    "stateValueBytes": 5000
  },
  "effective": {
    "transportBytes": 5000,
    "viewBytes": 5000,
    "stateBytes": 5000,
    "stateValueBytes": 5000
  }
}
```

## Combinations that are rejected

`eventBytes` must be at least the effective `viewBytes`:

<!-- example: eventBelowView -->
```json
{
  "requested": {
    "transportBytes": 1000,
    "viewBytes": 900,
    "eventBytes": 100
  },
  "error": "event_bytes must be at least view_bytes after clamping"
}
```

The backlog pause threshold must be greater than the warning threshold, so equal values are rejected:

<!-- example: equalThresholds -->
```json
{
  "requested": {
    "backlogWarnAfterMs": 300000,
    "backlogPauseAdmissionAfterMs": 300000
  },
  "error": "backlog admission thresholds are out of range"
}
```

`backlogWarnAfterMs` and `backlogPauseAdmissionAfterMs` are internal fields of the Rust `LimitSet`.
They are not part of the TypeScript `HostLimitsOptions`. The default warning is five minutes
(300,000 ms) and the default pause is thirty minutes (1,800,000 ms).

The `error` text above is the message of `LimitSet::normalize`. Host startup currently reports only
`invalid host configuration field: hostConfig.runtime`, which TypeScript returns as `INVALID_INPUT`.

## Parents of each limit

| Requested value | Controlling parent | Note |
| --- | --- | --- |
| `documentBytes` | `transportBytes` | — |
| `viewBytes` | `transportBytes` | — |
| `eventBytes` | `transportBytes` | — |
| `replayPageBytes` | `transportBytes` | — |
| `stateBytes` | `viewBytes` | — |
| `metadataBytes` | `viewBytes` | — |
| `timelineEntryBytes` | `viewBytes` | — |
| `traceCaptureBytes` | `viewBytes` | Internal field. |
| `hydratedOutputBytes` | `viewBytes` | — |
| `stateValueBytes` | `stateBytes` | — |
| `variablesBytes` | `stateBytes` | — |
| `sharedStateValueBytes` | `stateValueBytes` | — |
| `sharedStateKeys` | `stateKeys` | — |
| `secretValueBytes` | `secretTotalBytes` | — |

## Defaults used on this page

<!-- example: defaults -->
```json
{
  "transportBytes": 16777216,
  "documentBytes": 4194304,
  "viewBytes": 12582912,
  "stateBytes": 4194304,
  "stateValueBytes": 262144,
  "variablesBytes": 1048576,
  "eventBytes": 16777216,
  "backlogWarnAfterMs": 300000,
  "backlogPauseAdmissionAfterMs": 1800000
}
```

## Other settings

The [host option inventory](../../sdk/metadata/inventory/host-options-inventory.json) lists every
option, including the advanced limits, and the
[configuration reference](../reference/configuration.md) describes the configuration keys.
