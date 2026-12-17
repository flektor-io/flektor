# RFC SDK-05: Service runtime profile for embedded services

**Status:** Implementation complete with target miss recorded (2026-12-06). WPs 1–7 are implemented; the service-profile E2E passes 11 tests and 23 assertions on clean source commit `37f835e478139b208a048a48c1aae263f9543d3b`. The 1,800-second pre-release run is complete but fails all three sustained gates: last-half RSS range is 51.93% (limit 10%), third-window successful throughput falls to 76.50% (minimum 95%), and the generator offers 19.695/s against 25/s. The service profile is not release-ready. Universal-target size evidence and exact-SHA artifact validation remain pending; runtime-memory follow-up stays with PERF-15 WP8.

This closed RFC is summarized in the [decision record](../architecture/decisions/SDK-05-service-runtime-profile.md). The full proposal and implementation history remain available in Git history.

## Preserved legacy anchors

These anchors keep existing links to this RFC path working.

<a id="rfc-sdk-05-service-runtime-profile-for-embedded-services"></a>
<a id="how-to-use-this-rfc-read-first"></a>
<a id="summary"></a>
<a id="initial-evidence-before-wp1"></a>
<a id="current-implementation-evidence"></a>
<a id="goals-and-non-goals"></a>
<a id="decided-design"></a>
<a id="wp1-profile-definition"></a>
<a id="wp2-in-process-provider-composition"></a>
<a id="wp3-project-and-sdk-selection"></a>
<a id="wp4-otlp-exporter-options"></a>
<a id="wp5-release-and-size"></a>
<a id="wp6-documentation"></a>
<a id="wp7-native-allocator-for-linux-service-builds-amendment-2026-12-01"></a>
<a id="validation"></a>
<a id="candidate-evidence"></a>
<a id="compatibility-and-performance-impact"></a>
<a id="risks-and-mitigations"></a>
<a id="rollback"></a>
<a id="references"></a>
