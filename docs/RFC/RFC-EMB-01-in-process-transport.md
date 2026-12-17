# RFC EMB-01: In-process transport for embedded Hosts

**Status:** implemented 2026-12-13 (WP1–WP4). A Rust `in_process` session now serves its Host in memory by default through the same Connect-JSON gateway and gRPC services, with the same bearer-token authentication; `SessionTransport::Loopback` keeps the listeners. The measurement record shows about 0.27 ms and 29 KB to 35 KB saved per call. Exact-SHA CI evidence remains pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/EMB-01-in-process-transport.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-emb-01-in-process-transport-for-embedded-hosts"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-transport-seam"></a>
<a id="wp2-identity-and-authorization"></a>
<a id="wp3-opt-out-and-listeners"></a>
<a id="wp4-measurement"></a>
<a id="implementation-2026-12-13"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
