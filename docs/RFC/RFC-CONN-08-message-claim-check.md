# RFC CONN-08: Claim-check for large message payloads

**Status:** Complete 2026-12-14. Kafka, AMQP, and SQS provider bindings support opt-in claim-check publish and consume, including bounded S3-compatible object access, digest validation, stable errors, and the SQS AWS extended-client wire format. The selected credential source is explicit access-key and secret-key handles resolved through `SecretHandleResolver`. Unit coverage passed locally; the Docker-backed LocalStack SQS claim-check promotion passed 1/1 within the 4/4 messaging promotion suite. Exact-SHA CI remains pending.

This closed RFC is summarized in the [decision record](../architecture/decisions/CONN-08-message-claim-check.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-conn-08-claim-check-for-large-message-payloads"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-destination-configuration"></a>
<a id="wp2-publish-path"></a>
<a id="wp3-consume-path"></a>
<a id="wp4-sqs-extended-client-mode"></a>
<a id="wp5-documentation"></a>
<a id="implementation-guide"></a>
<a id="validation"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
