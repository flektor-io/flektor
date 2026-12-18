# JSON Schema conformance subset

`draft2020-12/profile.json` contains selected, unmodified test groups from the official
[JSON-Schema-Test-Suite](https://github.com/json-schema-org/JSON-Schema-Test-Suite), specifically
the `tests/draft2020-12` files for the 21 keywords accepted by Flektor Schema Profile v1.
`profile.json` contains 20 groups and 91 test cases. `unsupported.json` contains two official
groups used to document profile differences. Its email group describes annotation-only behavior;
Flektor intentionally asserts its supported formats and skips that group's incompatible compile
expectation. The source suite's MIT license is included in this directory.

`flektor-profile-v2/cases.json` contains the Flektor-specific profile cases. It has 22 groups and
75 cases, including the `date`, `uuid`, `email`, `ipv4`, and `ipv6` format assertions.

The fixture audits only these selected cases. It does not claim full Draft 2020-12 conformance.
Unsupported keywords are covered separately by the official-suite rejection cases and the
validator's stable-code checks.
