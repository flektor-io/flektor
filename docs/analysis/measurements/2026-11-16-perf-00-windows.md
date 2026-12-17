# Measurement: PERF-00 Windows baseline, B01–B28

- Commit: f6b21c830b9b37f3efd41c735dbb9c9e5aa7e68a (dirty: false)
- Toolchain: rustc 1.97.1 (8bab26f4f 2026-07-14), target x86_64-pc-windows-msvc, release
- Machine: AMD Ryzen 7 7700X, 8 cores / 16 logical processors, 27.66 GiB RAM, Windows 11 Pro build 10.0.26300
- Features: campaign-metrics for timing; campaign-metrics,alloc-profile for DHAT; postgres-integration for B15, B16, and B23
- Phase: before

## Commands

Timing matrix (67 accepted JSON records; warmup 3, measured iterations 5):

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf00-windows'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_WARMUP='3'
$env:FLEKTOR_BENCH_ITERATIONS='5'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics'
pwsh -NoProfile -File target/profiling/perf00-timing-matrix.ps1
~~~~

PostgreSQL matrix (one passing ignored integration test emitted nine measurement records; local Docker testcontainer):

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf00-windows'
$env:PROTOC='C:\Users\dylan\AppData\Local\Microsoft\WinGet\Packages\Google.Protobuf_Microsoft.Winget.Source_8wekyb3d8bbwe\bin\protoc.exe'
$env:FLEKTOR_TEST_SERVICES='1'
$env:FLEKTOR_BENCH_ITERATIONS='5'
cargo test --jobs 1 -p flektor-infrastructure-storage-postgres --release --test postgres_measurements -- --ignored --nocapture
~~~~

The allocation driver used release, warmup 0, one measured iteration, and features campaign-metrics,alloc-profile:

~~~~powershell
pwsh -NoProfile -File target/profiling/perf00-allocation-matrix.ps1
~~~~

That driver produced 20 validated profiles, then remained without output at B21/10,000. A direct retry also produced no JSON or DHAT output in 25 minutes and was stopped. The completed B21 and B22 allocation profiles therefore use size 1,000; the B20 allocation profile uses size 512. Their timing lanes still include every D5 size. Each accepted allocation record has its own output JSON and DHAT file under target/profiling.

B21 allocation profile at size 1,000:

~~~~powershell
$env:FLEKTOR_BENCH_LANE='flow_control_release'
$env:FLEKTOR_BENCH_SIZE='1000'
$env:FLEKTOR_BENCH_WARMUP='0'
$env:FLEKTOR_BENCH_ITERATIONS='1'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics,alloc-profile'
$env:FLEKTOR_DHAT_OUTPUT='target/profiling/perf00-flow_control_release-1000.dhat.json'
.\target\perf00-windows\release\runtime_benchmark.exe --output target/profiling/perf00-flow_control_release-1000-alloc-run.json
~~~~

B22 allocation profile at size 1,000:

~~~~powershell
$env:FLEKTOR_BENCH_LANE='entity_inbox'
$env:FLEKTOR_BENCH_SIZE='1000'
$env:FLEKTOR_BENCH_WARMUP='0'
$env:FLEKTOR_BENCH_ITERATIONS='1'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics,alloc-profile'
$env:FLEKTOR_DHAT_OUTPUT='target/profiling/perf00-entity_inbox-1000.dhat.json'
.\target\perf00-windows\release\runtime_benchmark.exe --output target/profiling/perf00-entity_inbox-1000-alloc-run.json
~~~~

B20 allocation profile at size 512:

~~~~powershell
$env:FLEKTOR_BENCH_LANE='stream_credit'
$env:FLEKTOR_BENCH_SIZE='512'
$env:FLEKTOR_BENCH_WARMUP='0'
$env:FLEKTOR_BENCH_ITERATIONS='1'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics,alloc-profile'
$env:FLEKTOR_DHAT_OUTPUT='target/profiling/perf00-stream_credit-512.dhat.json'
.\target\perf00-windows\release\stream_runtime_benchmark.exe --output target/profiling/perf00-stream_credit-512-alloc-run.json
~~~~

B28 artifact-size inventory command:

~~~~powershell
uv run --cache-dir target/tmp/perf00-uv-cache --offline --no-project python scripts/internal/artifact_sizes.py --profile release --output-dir target/profiling/perf00-artifact-size-report
~~~~

It ran successfully as a scanner but found zero measured artifacts and 100 required artifacts not measured because target/release-artifacts was absent. This is not an accepted B28 size baseline. The release workflow’s exact command, after artifacts and size inputs are staged, is:

~~~~bash
python3 scripts/internal/artifact_sizes.py --profile release --artifact-root target/release-artifacts --extra-root target/size-inputs --check --output-dir target/size-report
~~~~

## Timing results

All 67 rows below have commit f6b21c830b9b37f3efd41c735dbb9c9e5aa7e68a, dirty false, release profile, warmup 3, and five measured iterations. Allocation columns are populated only for the separately profiled lane size.

| Lane | Size | p50 ns | p95 ns | Alloc bytes | Alloc blocks | Workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| aggregate_count | 1000 | 48700 | 51900 | — | — | `sha256:5454ab09fc37cd4b5cea8510132f481c1f4adfb07ac3da35605b069e1d4d5f92` |
| aggregate_count | 10000 | 304300 | 363600 | 3366946 | 1879 | `sha256:10dff0d0f84c9be15393d2045608bdeac96d2a117b72ebe4dd985f8ad973d716` |
| aggregate_distinct_duplicates | 500 | 1178200 | 1223700 | — | — | `sha256:550ac4257a752336b3942d964b6ea26645461763e0aad5d054b66b03846a605f` |
| aggregate_distinct_duplicates | 2000 | 5159600 | 5218300 | — | — | `sha256:014d5a923f21b35707a4f0666583c68987e757f82429a7643494cbed30aac3eb` |
| aggregate_distinct_duplicates | 8000 | 20809800 | 21107300 | 208173902 | 1468801 | `sha256:e695097ad26fed33239229b7637020047aa3b5a0f410271001b13af3a2264af1` |
| aggregate_distinct_unique | 500 | 33470000 | 33897900 | — | — | `sha256:f1997d0aa53a56b13299d575bfbe91de5b8db76a0c207f01c28a9ed4190c87b2` |
| aggregate_distinct_unique | 2000 | 544796300 | 549523000 | — | — | `sha256:0af2ed16749f0587937028f3d3a14973f60ffdc75aa37fab83a916a984301dae` |
| aggregate_distinct_unique | 8000 | 8724989900 | 8832157400 | 90378526092 | 640161882 | `sha256:bfa311422d1675c1efc8f11cd3d57ad57ae0931a3966dda6846935d7e94db78f` |
| aggregate_sort_nested | 1000 | 74468600 | 84582500 | — | — | `sha256:1df1b0c443701d30ab0c61be352641e3fca8781974cb9b14a3afc5262f4a851a` |
| aggregate_sort_nested | 4000 | 373613800 | 379037800 | — | — | `sha256:b802a6e07428a887e366b5d471fbe9499af6015b6db60613118b243bfed53a5d` |
| aggregate_sort_nested | 10000 | 1032961500 | 1042398700 | 6467985828 | 46577980 | `sha256:cea94565ad4086037ef829aea97ef7f182fb3dff172ba28136fd20be267264a1` |
| attempt_materialization | 128 | 6700 | 6800 | — | — | `sha256:d8ad42a89e9b00a4a635a49bb16741b593741016d15eccf7f9eaaf6937251223` |
| attempt_materialization | 1024 | 42400 | 43400 | — | — | `sha256:9588235830be68ac0f84a03ee39904542db63eae4228b505f56cb2fe6f3a5624` |
| attempt_materialization | 8192 | 476000 | 554600 | 412145676 | 2412662 | `sha256:21777692fd5b06c0764fcc9a65700eca230a8155732fe68b2d708401a725f4c2` |
| broker_select | 1 | 25700 | 25800 | — | — | `sha256:975342f1b7fdfce79608889ad7885e38e8b5f6f4f6c9fa7fcba4512907956507` |
| broker_select | 16 | 467900 | 491000 | — | — | `sha256:1dba31e9076a8d9ec1310927e38344499659ccba2a6aee1d6fdbb164c6d5f926` |
| broker_select | 256 | 1912300 | 1932700 | 86635914 | 12625 | `sha256:3c29abc05e7868f0ef48ee8e1381055033c558b4460cc23c18a0e9cc9310c60c` |
| chain_execution | 16 | 31489200 | 31883000 | — | — | `activation-cost-chain_execution-16` |
| chain_execution | 256 | 1886814700 | 1907580800 | 45493109524 | 259118488 | `activation-cost-chain_execution-256` |
| decision_table_invoke | 100 | 296300 | 331200 | — | — | `sha256:d2814b19e86b27a8f81f4fc1064855b7983348b52c630c5e92bccccbbfac2c93` |
| decision_table_invoke | 1000 | 3484000 | 3498000 | — | — | `sha256:cb27395f92ff110349f78d63d6793b0f73f283d012a5fa5dd965ea061a7db5d5` |
| decision_table_invoke | 10000 | 50162300 | 54346400 | 483269697 | 1622379 | `sha256:8efd5df277c82175be3c6737b91452270336b49e358f038c858de0a0b6a96c1a` |
| entity_inbox | 100 | 10500 | 13900 | — | — | `sha256:0b89afc7d3b3a28f1560717eb4c5da7cb0ba3067a11fe604f29e96b5f4d5cc1e` |
| entity_inbox | 1000 | 75400 | 76400 | 86296203 | 930054 | `sha256:404232137be5c8bf6b3888580dad8569473a60daf87652f90762c71dcff6c0a3` |
| entity_inbox | 10000 | 983300 | 1002700 | — | — | `sha256:1bd27652c8b626a8d6672d90f0ae69e95c1e4e9975c05d9d89ca680e6e9e5603` |
| flow_control_release | 100 | 4809800 | 5641800 | — | — | `sha256:2835d3712a78062da0b2b05bc67c034fe1d8da090925fc2984cfd4f5d94bf26d` |
| flow_control_release | 1000 | 404043700 | 406074200 | 15876554037 | 89531055 | `sha256:44924b1f26238bd5c11d1a35d6ea888e177114c0c0bcecb0d814f533f88229f2` |
| flow_control_release | 10000 | 76666446500 | 78039268300 | — | — | `sha256:2575a7ea6113be0402d30e3a67971cf10003620ae0d1d5904c3a5e136f3fc152` |
| graphql_size_check | 1048576 | 709500 | 728800 | — | — | `sha256:c9ca696ab46439030da160ea6e107dcb9e53af3861fb72a91a500e26d3cf5253` |
| graphql_size_check | 8388608 | 4071100 | 4195700 | — | — | `sha256:6feafcd56b9ef69239e8621f57b81a5ca5d854d4a7769b301fc7007027c6c9a8` |
| graphql_size_check | 67108864 | 34650200 | 35063000 | 537052929 | 1856 | `sha256:74431b03c7f4bd58603df90bf190d2e0aeca5865b51df6ea992875d08bd2fbf9` |
| incident_derivation | 100 | 200 | 300 | — | — | `sha256:58bfbe951145643f7d9a9ebf010ab5e0d3589fc645b61dc0842a06a3ab4827ac` |
| incident_derivation | 1000 | 1000 | 1100 | — | — | `sha256:5e45d54df94e2a48ed71673b90fe9a3c6fb2c54823d1416e6fb7111ec5062a51` |
| incident_derivation | 10000 | 14400 | 14500 | 22062732 | 12102 | `sha256:58937f43895ffe02230ea760addc4f33b0662dcc646d01fe938d85701ee4cbc9` |
| metrics_emit | 1 | 3163900 | 3260900 | — | — | `sha256:0f8a19f847653c08e6fc6569fe902634df5ffb695537a6360143fd1e17e34e01` |
| metrics_emit | 4 | 871000 | 876000 | — | — | `sha256:a0afb44390a1c01bfed2cac12580128c61a9bb36b1569cc15c1cd3ff1c2c8702` |
| metrics_emit | 16 | 1116900 | 1181000 | 8784411 | 329575 | `sha256:c9f6a1d57c29e69b5099aa13213f6f6eea13c85311bf82dd8d943836dc7d672e` |
| plan_cache_hit | 1 | 917300 | 922300 | — | — | `sha256:65b71dd657479b6daa8bbe6a4c5362d5aae9c1b944af505e00aec2ea977be489` |
| plan_cache_hit | 4 | 2153100 | 2219800 | — | — | `sha256:48cd0c425bee8ec878910052d65caacaf5d1ced7cab132c41fa1d8204ef93b05` |
| plan_cache_hit | 16 | 2820900 | 2847400 | 1036575 | 67451 | `sha256:3e287ca82abbc14ee91fb8ca00fd9d6375af62b183ae28a3f2b278b74ddbb5bf` |
| plugin_index_validate | 100 | 284900 | 287400 | — | — | `sha256:87430e4270df340dec5aa3166535e95f5ff8b9cdfe69f246c6825f5377846798` |
| plugin_index_validate | 1000 | 9368800 | 9555300 | — | — | `sha256:2d656f313dcca2e6564b1c78f7855334f7328fe789ea35f8d7eb52dc309a925a` |
| plugin_index_validate | 8000 | 443560400 | 445311200 | 136193903 | 1167236 | `sha256:3f579b9caa202b8f1219b97f00bf41b35200a7341182d37849d4e5dbdb527ea5` |
| replay_append | 50 | 1821100 | 1827100 | — | — | `sha256:a03f549831ec57d044f6c327df61d5e3b9f531a470238d5b26117f09f7403a3b` |
| replay_append | 200 | 24270900 | 24476500 | — | — | `sha256:831981911672af28909807601c197fdab7ed705a1bcd4c5048882d5d3602b17d` |
| replay_append | 800 | 374813300 | 389149600 | 7329517645 | 57449400 | `sha256:6b5d6435cf19d29b2db5125ddf0ee5fc3507b3c3c75b96a59e398281f9412cc7` |
| replay_cursor_forward | 100 | 762800 | 764700 | — | — | `sha256:a58d4f58e78b76bc863c5d2a4e40c1ec4b353599b9d034443d6ce332a1041c95` |
| replay_cursor_forward | 1000 | 7462100 | 7537400 | — | — | `sha256:cdca00fb7d020add86e6faa973cdeb6c6c9005188779677d8d43c85ff6738b2c` |
| replay_cursor_forward | 10000 | 78689700 | 79329800 | 1376637963 | 11862736 | `sha256:29d5300a81316b09ef4d47c0f186d755685451407d4ee7bd8e96cd6f687dd944` |
| replay_state_size | 10 | 5405500 | 5578100 | — | — | `sha256:59659c042538fc0264d330cb99372cd2c41adb5a04485496428f700d9df7bdd2` |
| replay_state_size | 100 | 29704100 | 30281800 | — | — | `sha256:287c6017b2301899af7779b07ae0376f6fb4db7a44784f605267a77bf48dae77` |
| replay_state_size | 1000 | 187993000 | 189526000 | 3164209586 | 19817997 | `sha256:14646c388b7c6a060e747d689fe73bd31f523792ea6f4329f0bc07dfcbdba79b` |
| replay_validate | 100 | 396300 | 399800 | — | — | `sha256:a58d4f58e78b76bc863c5d2a4e40c1ec4b353599b9d034443d6ce332a1041c95` |
| replay_validate | 1000 | 3723800 | 3782100 | — | — | `sha256:cdca00fb7d020add86e6faa973cdeb6c6c9005188779677d8d43c85ff6738b2c` |
| replay_validate | 10000 | 37909000 | 38976900 | 820023922 | 7062509 | `sha256:29d5300a81316b09ef4d47c0f186d755685451407d4ee7bd8e96cd6f687dd944` |
| schema_pattern_properties | 16 | 22600 | 23000 | — | — | `sha256:a52407ca320179d19b8502390e3bd1444ab9336f6e0ba84ee1f8ee2afc7c5896` |
| schema_pattern_properties | 64 | 89200 | 93200 | — | — | `sha256:f4c7dbcf5cbe08a247449006ada95923d409df7480075abfaa7b0a8808191ed1` |
| schema_pattern_properties | 256 | 367500 | 370600 | 300777 | 4499 | `sha256:c4c623014c46703446fd622f31f7ee3dd0f02970384b802ae3ee896f5649028d` |
| schema_unique_items | 200 | 153800 | 165900 | — | — | `sha256:e4a7edd25fef8d708ca500ecf71b15b53b353ac470c18b090a36ba1ac1ce1496` |
| schema_unique_items | 800 | 2453900 | 2568300 | — | — | `sha256:7e33a7d4139f8865b8d9af2d55928d82fa0d8a59e4cc7ebe0f5eac0d53bd7337` |
| schema_unique_items | 3000 | 35044800 | 35243000 | 2508653 | 16860 | `sha256:f4c84e4196b9ab64de7582792aea72cf74e05bcf5532ba0987ba82761c21261a` |
| stream_credit | 8 | 7400 | 7500 | — | — | `sha256:c298e1a240f5a1ed95a765b9fcab5e8df5fbd1299b341de78b30b3345999bb3f` |
| stream_credit | 64 | 56500 | 56800 | — | — | `sha256:16bb21d79c82001f333843b89964abcdbbcee3ab7c74351d2e798feef07ecdc9` |
| stream_credit | 512 | 465400 | 475500 | 6215398 | 101368 | `sha256:3bd53b93310001e8f52fd83915080b7214ea4bd002db84c5f14747abd2f27512` |
| timeline_growth | 100 | 97300 | 99800 | — | — | `sha256:fc7b993155f2a917799dcbf21bf1dc1365cbb3f7e2961930c982814f2421fe1b` |
| timeline_growth | 1000 | 693200 | 709600 | — | — | `sha256:dd47073c0abbf83b943cebdbb5eae023b6abce2942293e617efda25f54cf8cb2` |
| timeline_growth | 10000 | 7605700 | 7862300 | 148768616 | 312298 | `sha256:3414d979b5a6d25636c532a9134aedaf1f9347dc3f66e1f3a1768f0c2e77418a` |


## PostgreSQL results

| Lane | Size | p50 ns | p95 ns | viewJsonBytes | eventJsonBytes | outputBytes | Workload digest |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| commit_bytes | 50 | 5644100 | 54813900 | 2560 | 186461 | 189021 | `sha256:4b9c994c95960bb2aacf2ea281e8e91c0e45b347c4e028cac50417d34da4ba8a` |
| commit_bytes | 200 | 54554900 | 109749900 | 4386 | 1145511 | 1149897 | `sha256:ce0040483df6dabf338da115334906817ce593c61322b1590e23d9adb33fbbdd` |
| commit_bytes | 800 | 65647900 | 114091400 | 11813 | 10619213 | 10631026 | `sha256:e602c33291563d9237fea3f81840b24f83955e4df2d8234f226c8bb0df619b17` |
| outbox_lease | 1 | 1224000 | 1957800 | — | — | 0 | `sha256:d6e9516357a86d3b0713779ce77f5869ad9af6d9a99ba9cb5f87385437c3d9c4` |
| outbox_lease | 64 | 19111000 | 19838300 | — | — | 0 | `sha256:e8a042d0ebf490ca7687e92bdae35d8e5e6f4083a3a627e2cfa8207b5d6770f5` |
| outbox_lease | 1000 | 279051100 | 303791200 | — | — | 0 | `sha256:222644da12adf525f3ce04eb3f2955473bf6b50cc90e2c2c66f410ca697a8aa8` |
| visibility_commit | 100 | 3790000 | 4171100 | — | — | 0 | `sha256:cbab4cfd8db2cdde2e95bdb3a6ada0745f4861a8f31d7da896fd88cf0de9ccd1` |
| visibility_commit | 1000 | 5840800 | 7466400 | — | — | 0 | `sha256:b0f7dc9e8336fa98b43133e4504667bc9ca468f6cf1215f20b5b65abff0cc45c` |
| visibility_commit | 10000 | 36224700 | 60324700 | — | — | 0 | `sha256:957e439b8641aa2bf6f8d27b4bb91dbdccc01d21375f8345d56fb500abaf3f96` |

## Allocation results

| Lane | Profile size | Total bytes | Total blocks |
| --- | ---: | ---: | ---: |
| aggregate_count | 10000 | 3366946 | 1879 |
| aggregate_distinct_duplicates | 8000 | 208173902 | 1468801 |
| aggregate_distinct_unique | 8000 | 90378526092 | 640161882 |
| aggregate_sort_nested | 10000 | 6467985828 | 46577980 |
| attempt_materialization | 8192 | 412145676 | 2412662 |
| broker_select | 256 | 86635914 | 12625 |
| chain_execution | 256 | 45493109524 | 259118488 |
| decision_table_invoke | 10000 | 483269697 | 1622379 |
| entity_inbox | 1000 | 86296203 | 930054 |
| flow_control_release | 1000 | 15876554037 | 89531055 |
| graphql_size_check | 67108864 | 537052929 | 1856 |
| incident_derivation | 10000 | 22062732 | 12102 |
| metrics_emit | 16 | 8784411 | 329575 |
| plan_cache_hit | 16 | 1036575 | 67451 |
| plugin_index_validate | 8000 | 136193903 | 1167236 |
| replay_append | 800 | 7329517645 | 57449400 |
| replay_cursor_forward | 10000 | 1376637963 | 11862736 |
| replay_state_size | 1000 | 3164209586 | 19817997 |
| replay_validate | 10000 | 820023922 | 7062509 |
| schema_pattern_properties | 256 | 300777 | 4499 |
| schema_unique_items | 3000 | 2508653 | 16860 |
| stream_credit | 512 | 6215398 | 101368 |
| timeline_growth | 10000 | 148768616 | 312298 |


## Scaling slopes

The slope is k = log(p50 at largest size / p50 at smallest size) / log(largest size / smallest size). Thresholds follow measurements/README.md: below 1.2 is linear or better, 1.2–1.7 is super-linear, and 1.7 or greater is quadratic-like. B12 is partial because size 4,096 did not complete.

| RFC lane | Size range | p50 slope k | Classification |
| --- | ---: | ---: | --- |
| B01 `aggregate_count` | 1000–10000 | 0.80 | linear or better |
| B03 `aggregate_distinct_duplicates` | 500–8000 | 1.04 | linear or better |
| B02 `aggregate_distinct_unique` | 500–8000 | 2.01 | quadratic-like |
| B04 `aggregate_sort_nested` | 1000–10000 | 1.14 | linear or better |
| B17 `attempt_materialization` | 128–8192 | 1.03 | linear or better |
| B18 `broker_select` | 1–256 | 0.78 | linear or better |
| B12 `chain_execution` | 16–256 | 1.48 | super-linear |
| B25 `decision_table_invoke` | 100–10000 | 1.11 | linear or better |
| B22 `entity_inbox` | 100–10000 | 0.99 | linear or better |
| B21 `flow_control_release` | 100–10000 | 2.10 | quadratic-like |
| B26 `graphql_size_check` | 1048576–67108864 | 0.93 | linear or better |
| B14 `incident_derivation` | 100–10000 | 0.93 | linear or better |
| B19 `metrics_emit` | 1–16 | -0.38 | linear or better |
| B07 `plan_cache_hit` | 1–16 | 0.41 | linear or better |
| B24 `plugin_index_validate` | 100–8000 | 1.68 | super-linear |
| B09 `replay_append` | 50–800 | 1.92 | quadratic-like |
| B10 `replay_cursor_forward` | 100–10000 | 1.01 | linear or better |
| B11 `replay_state_size` | 10–1000 | 0.77 | linear or better |
| B08 `replay_validate` | 100–10000 | 0.99 | linear or better |
| B06 `schema_pattern_properties` | 16–256 | 1.01 | linear or better |
| B05 `schema_unique_items` | 200–3000 | 2.00 | quadratic-like |
| B20 `stream_credit` | 8–512 | 1.00 | linear or better |
| B13 `timeline_growth` | 100–10000 | 0.95 | linear or better |
| B15 commit_bytes | p50, sizes 50–800 | 0.89 | linear or better |
| B15 commit_bytes | eventJsonBytes, sizes 50–800 | 1.46 | super-linear |
| B15 commit_bytes | outputBytes, sizes 50–800 | 1.45 | super-linear |
| B15 commit_bytes | viewJsonBytes, sizes 50–800 | 0.55 | linear or better |
| B16 visibility_commit | p50, sizes 100–10,000 | 0.49 | linear or better |
| B23 outbox_lease | p50, sizes 1–1,000 | 0.79 | linear or better |


## D6 gaps and interpretation

- B12 `chain_execution` was reformulated after the single 4,096-node workflow reached a 14.96 GiB working set on this 27.66 GiB host. The replacement executes 16 independent 256-mapping-node chains, covering 4,096 logical mapping nodes while bounding each process to one chain. This adds 16 terminal nodes, so the measured work has 4,112 activations. The segment distribution is a composite baseline, not a single 4,096-node chain; do not use it to calculate a cross-size slope with the 16- and 256-node single-chain rows.
- B21 flow_control_release: the 10,000-key DHAT attempt produced no files in 25 minutes; allocation data is recorded at size 1,000. The normal timing run at 10,000 completed and is present in the timing table.
- B28 release sizes: no staged release artifacts were available locally; the report found 0 of 100 required artifacts. The CI release-size command above remains pending.
- B15 p50 slope is 0.89; cumulative eventJsonBytes and outputBytes slopes are 1.46 and 1.45, respectively. These values do not meet the RFC’s quadratic-like threshold.
- B16 p50 slope is 0.49. B23 p50 slope is 0.79.
- Quadratic-like Windows timing slopes include aggregate_distinct_unique at 2.01, schema_unique_items at 2.00, replay_append at 1.92, and flow_control_release at 2.10. These are measured before values; downstream RFCs must apply their own acceptance and rejection criteria.
- DHAT totals are cumulative allocation bytes and blocks, not peak live bytes, and are not latency measurements.
- B15/B16/B23 ran on a local PostgreSQL 11-alpine testcontainer. All records were clean and tagged with the baseline commit.
- The Windows baseline is complete for locally available lanes. B12 uses the documented segmented workload and B27 ran under Bun 1.4.4. B28 remains pending on the release CI runner; this measurement-only CI result does not block the next RFC.

## B12 segmented workload and B27 follow-up

Both follow-up measurements ran from a clean checkout at baseline commit
`f6b21c830b9b37f3efd41c735dbb9c9e5aa7e68a` (`dirty: false`). B12 uses release mode,
`campaign-metrics`, zero warmups, and one measured iteration per fresh process. Each process runs a
256-mapping-node chain and reports 257 activations. The 16-process distribution covers 4,096
mapping nodes in total. Startup is excluded by the benchmark timer. The raw records and aggregate
are retained under the ignored `target/profiling/perf00-chain_execution-4096-segments/` directory.

The same 256-node workload has a previously recorded DHAT profile: 45,493,109,524 cumulative
allocation bytes and 259,118,488 cumulative blocks over three warmups and five measured
iterations. DHAT totals are not live-memory measurements.

| Measurement | Workload | p50 | p95 | Additional result |
| --- | --- | ---: | ---: | --- |
| B12 segmented chain | 16 × 256 mapping nodes; 4,112 activations including terminals | 1,639,758,600 ns per segment | 1,712,528,400 ns per segment | 6,380,383 ns p50 and 6,663,534 ns p95 per activation; 1,387,507,712-byte peak process working set |
| B27 `encode_envelope` | 64 KiB | 35,100 ns | 40,100 ns | 65,549 output bytes; 33,792-byte `heapUsed` delta |
| B27 `encode_envelope` | 512 KiB | 201,100 ns | 436,100 ns | 524,301 output bytes; 0-byte `heapUsed` delta |
| B27 `encode_envelope` | 2 MiB | 152,500 ns | 750,000 ns | 2,097,165 output bytes; 208-byte `heapUsed` delta |
| B27 `encode_envelope_oversized` | 16 MiB rejected | 33,600 ns | 33,600 ns | `RangeError`; no output |

B27 used Bun 1.4.4, workload revision `sdk-envelope-perf00-v1`, and digest
`sha256:6cccc8da39a3cc0a36c568cfbc579bbfd7520307cea19502ac8a27a0f972140a`. Its raw JSON is
`target/profiling/perf00-typescript-envelope-bun.json`.

Reproduce B12 from a clean baseline checkout with this PowerShell setup and loop:

~~~~powershell
$env:CARGO_TARGET_DIR='target/perf00-b12'
$env:PROTOC='C:\Users\dylan\AppData\Local\Microsoft\WinGet\Packages\Google.Protobuf_Microsoft.Winget.Source_8wekyb3d8bbwe\bin\protoc.exe'
cargo build --jobs 1 -p flektor-app-benchmarks --release --bin activation_cost_benchmark --features campaign-metrics
$env:FLEKTOR_BENCH_LANE='chain_execution'
$env:FLEKTOR_BENCH_SIZE='256'
$env:FLEKTOR_BENCH_WARMUP='0'
$env:FLEKTOR_BENCH_ITERATIONS='1'
$env:FLEKTOR_BENCH_PROFILE='release'
$env:FLEKTOR_BENCH_FEATURES='campaign-metrics'
$segmentDirectory='target/profiling/perf00-chain_execution-4096-segments'
New-Item -ItemType Directory -Force $segmentDirectory | Out-Null
$peakWorkingSets=@()
for ($segment=1; $segment -le 16; $segment++) {
  $outputPath=Join-Path $segmentDirectory ('segment-{0:D2}.json' -f $segment)
  $process=Start-Process -FilePath 'target/perf00-b12/release/activation_cost_benchmark.exe' -ArgumentList @('--output',$outputPath) -PassThru
  $peakWorkingSet=0L
  do {
    $process.Refresh()
    if (-not $process.HasExited) { $peakWorkingSet=[Math]::Max($peakWorkingSet,$process.WorkingSet64) }
    Start-Sleep -Milliseconds 20
  } while (-not $process.HasExited)
  if ($process.ExitCode -ne 0) { throw "Segment $segment exited with $($process.ExitCode)" }
  $peakWorkingSets += $peakWorkingSet
}
$records=@(Get-ChildItem $segmentDirectory -Filter 'segment-*.json' | ForEach-Object { Get-Content $_.FullName -Raw | ConvertFrom-Json })
if ($records.Count -ne 16 -or @($records | Where-Object { $_.git.commit -ne 'f6b21c830b9b37f3efd41c735dbb9c9e5aa7e68a' -or $_.git.dirty -or $_.digest -ne 'activation-cost-chain_execution-256' -or $_.measurements[0].size -ne 256 -or $_.measurements[0].counters.activations -ne 257 }).Count -ne 0) { throw 'Segment records do not match the baseline workload' }
$times=@($records | ForEach-Object { [double]$_.measurements[0].p50Nanos } | Sort-Object)
$perActivation=@($records | ForEach-Object { [double]$_.measurements[0].p50PerActivationNanos } | Sort-Object)
$p50Index=[Math]::Floor(($times.Count - 1) * 0.50)
$p95Index=[Math]::Ceiling(($times.Count - 1) * 0.95)
[pscustomobject]@{p50SegmentNanos=$times[$p50Index];p95SegmentNanos=$times[$p95Index];p50PerActivationNanos=$perActivation[$p50Index];p95PerActivationNanos=$perActivation[$p95Index];peakWorkingSetBytes=($peakWorkingSets | Measure-Object -Maximum).Maximum} | Format-List
~~~~

The reported p50 and p95 are the benchmark's per-segment values across the 16 single-iteration
records with digest `activation-cost-chain_execution-256`; per-activation values divide each
segment sample by 257 before taking the same percentiles. Peak working set was sampled every 20 ms
while each process was running. B27's exact command was
`bun sdk/typescript/scripts/bench-envelope.ts`; its generated SDK ABI descriptor was copied from
the canonical `contracts/1.0.0/sdk-abi.json` input using the copy operation from
`scripts/generate-contracts.ts`, because the ignored generated directory is not present in a clean
worktree. Bun's frozen dependency install could not access a temporary directory in this sandbox,
and the full generator consequently lacked `json-schema-to-typescript`; the B27 script itself ran
under Bun and emitted all four expected records.

Pending validation on CI after release artifact staging:

~~~~sh
python3 scripts/internal/artifact_sizes.py --profile release --artifact-root target/release-artifacts --extra-root target/size-inputs --check --output-dir target/size-report
~~~~

## Validation

- cargo test --jobs 1 -p flektor-app-benchmarks: 50 passed after gating the campaign-metrics-only unit test.
- cargo test --jobs 1 -p flektor-app-benchmarks --features campaign-metrics --bin authoring_benchmark validation_counts_readiness_index_builds_with_campaign_metrics: 1 passed.
- cargo test --jobs 1 -p flektor-app-benchmarks --features campaign-metrics --bin activation_cost_benchmark attempt_materialization: 2 passed.
- cargo test --jobs 1 -p flektor-app-benchmarks --features campaign-metrics --bin activation_cost_benchmark chain_runner_restarts_runtime: 1 passed.
- cargo test --jobs 1 -p flektor-infrastructure-storage-postgres --release --test postgres_measurements -- --ignored --nocapture: 1 passed; emitted nine measurement records.
- cargo build --jobs 1 -p flektor-app-benchmarks --release --bins: passed.
- cargo build --jobs 1 -p flektor-app-benchmarks --release --bins --features alloc-profile: passed.
- cargo build --jobs 1 -p flektor-app-benchmarks --release --bin activation_cost_benchmark --features campaign-metrics: passed on baseline f6 in 7m47s; `protoc` 36.2 required running outside the sandbox after Windows error 623.
- B12 segmented workload: 16 of 16 fresh-process samples passed metadata and expected-count checks; all reported clean baseline commit f6, digest `activation-cost-chain_execution-256`, 256 nodes, and 257 activations.
- `bun sdk/typescript/scripts/bench-envelope.ts`: completed under Bun 1.4.4 and emitted four B27 measurement rows on baseline f6 (`dirty: false`).
- The combined campaign-metrics and alloc-profile release benchmark build passed before the baseline campaign.
- The initial default package test run failed because its metrics-only assertion ran without campaign-metrics; gating that test fixed the default run. The feature-enabled focused test passed.
- ./scripts/check.sh api previously stopped at flektor-assemble’s Windows D17 failure; it is deferred until after DEV-00, per the recorded user direction.
- The updated `./scripts/check.sh docs` passed from Git Bash with Python 3.12.3; the permanent-documentation language check and all 1,301 local Markdown links passed.
- The one full `./scripts/check.sh` attempt stopped at `flektor-assemble` with Windows D17: an include path was outside the workspace (exit 1). Repeat `./scripts/check.sh` after DEV-00, per the owner's direction; no later suites ran. Its timing-summary hook could not resolve Python 3 from the PowerShell-launched Git Bash environment; the docs suite passed in a direct Git Bash invocation.
- `./scripts/check.sh api` remains deferred until after DEV-00 because of its earlier Windows D17 failure; it was not rerun here.
