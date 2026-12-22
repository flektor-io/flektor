# Changelog

Release notes are generated from Conventional Commits. Published sections are verified against version tags; the untagged 0.1.0 section is a release candidate.

## 0.1.0

### Fixes

- **fix:** restore repository checks after the RFC implementation batch (`b70a0c90`)
- **fix(host):** keep pending results from blocking new executions (`a103f067`)
- **fix(host):** deliver terminal signals to runtimes that already started (`abfbe070`)
- **fix(deps):** update wasmtime to 48.0.12 (`78793923`)
- **fix(ssh):** enable the russh algorithms the profile permits (`994a19e3`)

### Performance

- **perf(runtime):** shorten volatile start admission (`45c6e1bc`)
- **perf(host):** read only the needed facts around a PostgreSQL delivery (`6e2e179a`)
- **perf(core):** restore planner facts from history in one pass (`a948968e`)
- **perf(runtime):** share the membership lease check between executions (`68e99f3c`)
- **perf:** land validated RFC implementation batch (`82005100`)
- **perf(runtime):** measure only changed payload in volatile commits (`c492f64a`)
- **perf(runtime):** collect blob references only when a blob is stored (`e47802b6`)
- **perf(runtime):** stop copying node outputs in graph completion (`5ea18730`)
- **perf(contracts):** share timeline trigger maps copy-on-write (`08a2ad2f`)
- **perf(runtime):** deserialize values by reference (`a7568b75`)
- **perf(contracts):** share large ExecutionView subtrees copy-on-write (`25cd39f7`)
- **perf(runtime):** stop copying the owned view on the completion path (`315414f7`)

### Refactoring

- **refactor(runtime):** give redaction and transition helpers an owner (`84954b41`)
- **refactor(runtime):** let tenant records own their state keys (`a53affd2`)
- **refactor:** satisfy the workspace ownership lints (`bf01099c`)
- **refactor:** restore the architecture guard baselines (`b0d4638f`)
- **refactor(sdk):** share generated limits constants (`91ab63ba`)

### Documentation

- **docs(rfc):** plan public releases and prioritize Bun consumers (`0b688f2a`)
- **docs(rfc):** plan zero-cost releases and offline enterprise distribution (`9f42697c`)
- **docs(rfc):** add 25 product and architecture proposals and roadmap (`4e9e4b60`)
- **docs(rfc):** close cq1 dynamic dispatch audit (`e8630403`)
- **docs:** add performance RFCs 13â€“27 for stateless and durable workflows (`64ea1359`)
- **docs(rfc):** retract the four-client throughput regression (`abb7a882`)
- **docs(rfc):** record terminal signal and root index measurements (`6d1369fd`)
- **docs:** add performance RFCs for stateless execution and related components (`10f506ff`)
- **docs(rfc):** record stream identifier benchmark blocker (`eba8ab17`)
- **docs(rfc):** close cq1 wp1b as not adopted (`490b5472`)
- **docs:** add code quality and memory analysis with CQ RFCs (`a6e66b79`)

### Tests

- **test(host):** tolerate a server clock behind the client in queue retries (`dffe032b`)
- **test(cluster):** publish fixture containers on free loopback ports (`92f35685`)
- **test(host):** keep dynamic resolver reference coverage (`368b9af3`)
- **test(contracts):** stabilize copy-on-write allocation test (`c7a7519a`)

### Maintenance

- **chore:** consolidate local RFC work (`173f0168`)
- **chore(api):** refresh stale public API baselines (`c25b6c67`)
- **chore(changelog):** regenerate 0.1.0 notes after history consolidation (`a832d7e4`)
- **chore:** consolidate project history (`9986c0e6`)

### Support

- Native Host runtime artifacts target `aarch64-apple-darwin`, `aarch64-unknown-linux-gnu`, `aarch64-unknown-linux-musl`, `x86_64-pc-windows-msvc`, `x86_64-unknown-linux-gnu`, `x86_64-unknown-linux-musl`.
- Durable workflow persistence is supported with PostgreSQL.
- Flektor makes no latency, throughput, capacity, or service-level commitment.
