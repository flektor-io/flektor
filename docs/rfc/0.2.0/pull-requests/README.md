# Work orders by dependency order

[Plan](../../implementation-0.2.0.md) · [Guide](../README.md)

| PR | Requires | Work |
| --- | --- | --- |
| [12A](12A.md) | start | Pin API, feature, npm export and contract manifests with hashes. |
| [12B](12B.md) | 12A | Join declarations to installed entry points by stable ID and record actual executed counts. |
| [13A](13A.md) | 12B | Add fallible constructors and forward builder input to existing validators. Preserve non-exhaustive enums. |
| [13B](13B.md) | 13A | Generate strict input beside the existing wire type. Keep schema, generator and generated output in one change. |
| [13C](13C.md) | 13B | Build the ordered acquisition plan and its inverse. Share findings with the TS preflight surface. |
| [14A](14A.md) | 12B | Add `definitionLoadTimeoutMs` per waiter, retain a fixed generation ceiling, and prove a retired late load cannot register or remove its replacement. |
| [14B](14B.md) | 14A | Add a consumed-result classifier without replacing the existing error. Exercise the equivalent TS handle. |
| [15A](15A.md) | 12B | Use the same action encoder for legacy and typed calls. Record normalized wire messages. |
| [15B](15B.md) | 15A | Accept caller command identity and retain the authoritative execution and run in recovery metadata. |
| [15C](15C.md) | 15B | Seed one pending task per client and cut the first successful SubmitControl reply after durable commit. |
| [16A](16A.md) | 12B | Expose the worker family through both scoped and default sessions. Update generated session evidence. |
| [16B](16B.md) | 16A | Validate offset, requested count, decoded length and total before exposing bytes in both implementations. |
| [16C](16C.md) | 16B | Drive a real multipart upload through both clients and restart the catalog between pin and read. |
| [17A](17A.md) | 12B | Normalize only known structural fields and preserve opaque payloads. Compare public and legacy inputs. |
| [17B](17B.md) | 17A | Track lexical bindings in nested collections and expose synchronous callbacks with arity checks. |
| [17C](17C.md) | 17B | Use the same event tape and clock in installed native and Wasm consumers in both stepping modes. |
| [18A](18A.md) | 13C | Route by descriptor and defer opened until acquisition. Count unary and streaming RPCs at a loopback recorder. |
| [18B](18B.md) | 18A | Classify unavailable auxiliaries independently of mandatory stores. Validate names before building the bridge. |
| [18C](18C.md) | 18B | Capture ownership on registration and await reverse shutdown with a shared deadline. |
| [19A](19A.md) | 18C | Compile an external provider using public symbols only. Run the same authority transcript in TS and Rust. |
| [19B](19B.md) | 19A | Require atomic job intent for durable claims. Relay pending rows under the existing lease rules. |
| [19C](19C.md) | 19B | Run a two-owner handoff using a destination with a durable effect ledger. |
| [20A](20A.md) | 15C | Configure distinct scope credentials and seed isolated leased and stale runs before readiness. |
| [20B](20B.md) | 20A | Count successful upstream Apply replies separately from client responses across Connect and gRPC. |
| [20C](20C.md) | 20B | Archive a writer-version fixture and checksum its logical journal and pending work. Upgrade a copy twice. |
| [21A](21A.md) | 19C,20C | Place barriers at task read, conditional write and wake publication. Enumerate both winner orders. |
| [21B](21B.md) | 21A | Keep any repair at the conditional transition owner. Reuse persisted winners and retire obsolete timers. |
| [22A](22A.md) | 13C,19C,20C | Expose readiness stages and a scoped visibility watermark in both consumers. |
| [22B](22B.md) | 22A | Verify PostgresArchiveStore and fencing under the existing archive opt-in. Retain restore evidence. |
| [22G](22G.md) | 22B | Verify retention policy and archive status with safe object references in both SDKs. |
| [22C](22C.md) | 22G | Bind preview and ledger to one scoped preview identity. Persist item outcomes independently. |
| [22H](22H.md) | 22C | Test typed preview, apply and resume pages in both clients, preserving existing batch request types. |
| [22D](22D.md) | 22H | Install deployment registry with placement filtering and immutable active pins. |
| [23A](23A.md) | 15C | Implement typed tag history in both clients, rollout in TS and session repin through the existing transport. |
| [22I](22I.md) | 22D,23A | Attach rollout readiness to deployed builds and reuse 23A routes in TS and Rust. |
| [22E](22E.md) | 22I | Bind quotas and dequeue to fenced ownership. Keep intake disabled until recovery completes. |
| [22J](22J.md) | 22E | Expose virtual queue limits and readiness separately from broker selection in both configuration APIs. |
| [22F](22F.md) | 22J | Compose entity store, inbox and command outbox under a scoped key. Use conditional revision updates. |
| [22K](22K.md) | 22F | Expose scoped entity registration and command receipts alongside a Rust consumer. Publish feature evidence. |
| [23B](23B.md) | 23A | Bind each descriptor to a consumer call with distinct fixture roles. Check stability and audit behavior. |
| [24A](24A.md) | 13C,18C | Derive profile metadata from actual builds and report the remote option for Kafka. |
| [24B](24B.md) | 24A | Package a separate Kafka profile on verified targets and retain universal defaults. |
| [24C](24C.md) | 24B | Run the provider matrix with disposable credentials and one negative case per service. |
| [25A](25A.md) | 19C,24C | Generate descriptor coverage from the catalog and run the four named connectors plus reconciliation. |
| [25B](25B.md) | 25A | Capture destination ledgers for SQL, S3, messaging, CDC and bounded DataFrame fixtures. |
| [25C](25C.md) | 25B | Run isolated Python, shell, Docker, Kubernetes and SSH fixtures with resource IDs. |
| [25D](25D.md) | 25C | Run a packaged guest and Code worker with a registered custom operation from each SDK. |
| [26A](26A.md) | 13C,15C,18C | Project the registry without unchecked narrowing. Add delivery guidance and compare Rust envelopes. |
| [26B](26B.md) | 26A | Run a scoped observation recorder for errors, logs, traces, audit and explicitly enabled node capture. |
| [27A](27A.md) | 13C,14B,15C,16C,17C,23B,26B | Add registered typed workflows with checked inputs and terminal output decoding in both languages. |
| [27B](27B.md) | 27A | Run installed examples under minimal features, both module systems and optional peers absent. |
| [28A](28A.md) | 14B,17C,19C,25D,26B | Define fixed scenario sizes and a lifecycle counter for waits, credits and owned resources. |
| [28B](28B.md) | 28A | Interleave matched reference and candidate runs and retain raw measurements by target. |
| [30A](30A.md) | 12B | Freeze package identities and target mapping |
| [30B](30B.md) | 30A,25A | Expose neutral provider factories and opt-in sidecars for all 15 connectors |
| [30C](30C.md) | 30A,24A | Build metadata wrappers, platform packages, SBOMs and size reports |
| [30D](30D.md) | 30B,30C,18C | Verify the owner manifest and registry provenance before issuing any receipt |
| [30E](30E.md) | 30D | Add lock v2, explicit migration and atomic offline preparation |
| [30F](30F.md) | 30E,13C,26A | Resolve all first-party names from the consuming project in Node and Bun |
| [30G](30G.md) | 30E,24C | Integrate CLI and server preparation with scoped sidecar secret mediation |
| [30H](30H.md) | 30F,30G,25D,27B | Run cross-language provider and sidecar conformance for every supported target |
| [30I](30I.md) | 30H | Rehearse dual-channel release, receipt resumption and downgrade |
| [29A](29A.md) | 21B,22K,24C,25D,26B,27B,28B,30I | Install candidate archives into empty projects and verify actual loaded identity and launcher forwarding. |
| [29B](29B.md) | 29A | Compute closure over all predecessor receipts and compare tested and staged hashes before owner review. |
