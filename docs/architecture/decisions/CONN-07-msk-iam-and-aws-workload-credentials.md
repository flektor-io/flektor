# CONN-07: Amazon MSK IAM authentication and AWS workload credentials

**Outcome:** Cancelled.

**Context:** The Kafka provider authenticates with TLS or SASL PLAIN, SCRAM-SHA-256, and SCRAM-SHA-512 only. An MSK cluster with IAM access control requires SASL OAUTHBEARER with a short-lived token signed with AWS credentials. Every AWS-facing provider authenticates only with a long-lived access key pair stored behind secret handles. Kubernetes platforms issue short-lived credentials to pods through a projected web identity token or a container credentials endpoint, which include a session token that no provider accepts.

**Decision:** Cancelled 2026-12-03 at the owner's request. No work package was started. The design below is retained for historical context and does not authorize implementation.

**Evidence:** Cancelled 2026-12-03 at the owner's request. No work package was started. The design below is retained for historical context and does not authorize implementation.

**Consequences:** Additive. Existing bindings keep their fields; awsCredentials and AWS_MSK_IAM are optional new values. A credential refresh adds one STS call per role per credential lifetime. MSK IAM adds one local signature per token refresh, at most every 15 minutes per connection.

**Source:** [`docs/RFC/RFC-CONN-07-msk-iam-and-aws-workload-credentials.md`](../../RFC/RFC-CONN-07-msk-iam-and-aws-workload-credentials.md). **Related commit:** ["b181620ce50e"](https://github.com/flektor-io/flektor/commit/b181620ce50ebfb09d5e295cb049685733ba0c95).
