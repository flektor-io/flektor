# RFC CONN-01: HTTP connector contract completion

**Status:** Implemented 2026-11-24 (WPs 1–10); clean-tree B32–B34 characterization is recorded in the [measurement session](../analysis/measurements/2026-11-24-conn-01-http.md). The run is after-only and makes no performance improvement claim. Every declared request field now has runtime behavior or typed validation. Response decoding, pagination, authentication, authorized redirects, retry hints, per-binding limits, and observability are implemented. HTTP/2 is enabled and negotiates through ALPN when the peer supports it. Comparative HTTP/2 measurement remains pending because this local benchmark uses plain loopback HTTP; no HTTP/2 performance result is claimed. Owner decision recorded on 2026-11-18: JSON and text requests keep their normal encoding, binary response decoding is explicit, and the implicit decoder fails instead of corrupting binary bodies.

This closed RFC is summarized in the [decision record](../architecture/decisions/CONN-01-http-contract-completion.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-conn-01-http-connector-contract-completion"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="implementation-record"></a>
<a id="baseline-evidence-before-implementation"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-honest-contract"></a>
<a id="wp2-request-and-response-bodies"></a>
<a id="wp3-streaming-and-range"></a>
<a id="wp4-authentication"></a>
<a id="wp5-redirects"></a>
<a id="wp6-retry-hints"></a>
<a id="wp7-pagination"></a>
<a id="wp8-per-destination-limits-and-observability"></a>
<a id="wp9-transport-efficiency"></a>
<a id="wp10-tests-and-benchmarks"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
