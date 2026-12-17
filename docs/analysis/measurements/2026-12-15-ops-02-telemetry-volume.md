# OPS-02 telemetry volume measurement

**Date:** 2026-12-15. **Harness:** `apps/playground/tests/telemetry_volume.rs`.

The same eight workflows ran against the in-memory and PostgreSQL Host compositions. A local
OTLP HTTP collector captured the JSON log records after each export profile. Bytes are the UTF-8
JSON size of each log record, excluding the HTTP and OTLP batch envelopes. The baseline removes
the attributes added by OPS-02 from captured events before encoding. Current Full omits the
optional terminal summary; Lifecycle uses the same events, and Summary enables it. No workflow
log messages were emitted by these fixtures. Sizes vary with timestamps, durations and IDs.

Every scenario shared one trace and had distinguishable node spans in both compositions. The
five-node scenario also preserved the adopted trace. The wait scenario includes one event wake
and one timeout; actual wake event counts can differ between compositions. These are single-run
measurements, not throughput or provider billing estimates.

## memory

| Scenario | Baseline records / bytes | Full records / bytes | Lifecycle records / bytes | Summary records / bytes |
| --- | ---: | ---: | ---: | ---: |
| fanout_1 | 8 / 1868 | 8 / 3192 | 5 / 2574 | 2 / 1624 |
| fanout_32 | 70 / 16283 | 70 / 31123 | 36 / 24119 | 2 / 12901 |
| linear_160 | 322 / 74873 | 322 / 144725 | 162 / 111765 | 2 / 58901 |
| linear_40 | 82 / 19073 | 82 / 36541 | 42 / 28301 | 2 / 15097 |
| linear_5_adopted_trace | 12 / 2798 | 12 / 4990 | 7 / 3960 | 2 / 2346 |
| retry_success | 14 / 3292 | 14 / 5301 | 7 / 3667 | 6 / 2188 |
| terminal_failure | 4 / 935 | 4 / 1387 | 3 / 1181 | 2 / 895 |
| wait_wake_timeout | 10 / 2566 | 10 / 3186 | 6 / 2362 | 6 / 2326 |

### Records by event kind

Each cell is count, total bytes, and minimum–maximum bytes per record.

| Scenario | Profile | Event kind | Count | Total bytes | Bytes per record |
| --- | --- | --- | ---: | ---: | ---: |
| fanout_1 | Baseline | node_finished | 3 | 777 | 259–259 |
| fanout_1 | Baseline | node_started | 3 | 618 | 206–206 |
| fanout_1 | Baseline | workflow_finished | 1 | 263 | 263–263 |
| fanout_1 | Baseline | workflow_started | 1 | 210 | 210–210 |
| fanout_1 | Full | node_finished | 3 | 2101 | 691–705 |
| fanout_1 | Full | node_started | 3 | 618 | 206–206 |
| fanout_1 | Full | workflow_finished | 1 | 263 | 263–263 |
| fanout_1 | Full | workflow_started | 1 | 210 | 210–210 |
| fanout_1 | Lifecycle | node_finished | 3 | 2101 | 691–705 |
| fanout_1 | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| fanout_1 | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| fanout_1 | Summary | workflow_finished | 1 | 1414 | 1414–1414 |
| fanout_1 | Summary | workflow_started | 1 | 210 | 210–210 |
| fanout_32 | Baseline | node_finished | 34 | 8806 | 259–259 |
| fanout_32 | Baseline | node_started | 34 | 7004 | 206–206 |
| fanout_32 | Baseline | workflow_finished | 1 | 263 | 263–263 |
| fanout_32 | Baseline | workflow_started | 1 | 210 | 210–210 |
| fanout_32 | Full | node_finished | 34 | 23646 | 690–705 |
| fanout_32 | Full | node_started | 34 | 7004 | 206–206 |
| fanout_32 | Full | workflow_finished | 1 | 263 | 263–263 |
| fanout_32 | Full | workflow_started | 1 | 210 | 210–210 |
| fanout_32 | Lifecycle | node_finished | 34 | 23646 | 690–705 |
| fanout_32 | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| fanout_32 | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| fanout_32 | Summary | workflow_finished | 1 | 12691 | 12691–12691 |
| fanout_32 | Summary | workflow_started | 1 | 210 | 210–210 |
| linear_160 | Baseline | node_finished | 160 | 41440 | 259–259 |
| linear_160 | Baseline | node_started | 160 | 32960 | 206–206 |
| linear_160 | Baseline | workflow_finished | 1 | 263 | 263–263 |
| linear_160 | Baseline | workflow_started | 1 | 210 | 210–210 |
| linear_160 | Full | node_finished | 160 | 111292 | 689–705 |
| linear_160 | Full | node_started | 160 | 32960 | 206–206 |
| linear_160 | Full | workflow_finished | 1 | 263 | 263–263 |
| linear_160 | Full | workflow_started | 1 | 210 | 210–210 |
| linear_160 | Lifecycle | node_finished | 160 | 111292 | 689–705 |
| linear_160 | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| linear_160 | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| linear_160 | Summary | workflow_finished | 1 | 58691 | 58691–58691 |
| linear_160 | Summary | workflow_started | 1 | 210 | 210–210 |
| linear_40 | Baseline | node_finished | 40 | 10360 | 259–259 |
| linear_40 | Baseline | node_started | 40 | 8240 | 206–206 |
| linear_40 | Baseline | workflow_finished | 1 | 263 | 263–263 |
| linear_40 | Baseline | workflow_started | 1 | 210 | 210–210 |
| linear_40 | Full | node_finished | 40 | 27828 | 690–705 |
| linear_40 | Full | node_started | 40 | 8240 | 206–206 |
| linear_40 | Full | workflow_finished | 1 | 263 | 263–263 |
| linear_40 | Full | workflow_started | 1 | 210 | 210–210 |
| linear_40 | Lifecycle | node_finished | 40 | 27828 | 690–705 |
| linear_40 | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| linear_40 | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| linear_40 | Summary | workflow_finished | 1 | 14887 | 14887–14887 |
| linear_40 | Summary | workflow_started | 1 | 210 | 210–210 |
| linear_5_adopted_trace | Baseline | node_finished | 5 | 1295 | 259–259 |
| linear_5_adopted_trace | Baseline | node_started | 5 | 1030 | 206–206 |
| linear_5_adopted_trace | Baseline | workflow_finished | 1 | 263 | 263–263 |
| linear_5_adopted_trace | Baseline | workflow_started | 1 | 210 | 210–210 |
| linear_5_adopted_trace | Full | node_finished | 5 | 3487 | 692–705 |
| linear_5_adopted_trace | Full | node_started | 5 | 1030 | 206–206 |
| linear_5_adopted_trace | Full | workflow_finished | 1 | 263 | 263–263 |
| linear_5_adopted_trace | Full | workflow_started | 1 | 210 | 210–210 |
| linear_5_adopted_trace | Lifecycle | node_finished | 5 | 3487 | 692–705 |
| linear_5_adopted_trace | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| linear_5_adopted_trace | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| linear_5_adopted_trace | Summary | workflow_finished | 1 | 2136 | 2136–2136 |
| linear_5_adopted_trace | Summary | workflow_started | 1 | 210 | 210–210 |
| retry_success | Baseline | execution_suspended | 2 | 518 | 259–259 |
| retry_success | Baseline | node_finished | 1 | 259 | 259–259 |
| retry_success | Baseline | node_retrying | 2 | 604 | 302–302 |
| retry_success | Baseline | node_started | 3 | 618 | 206–206 |
| retry_success | Baseline | node_waiting | 2 | 412 | 206–206 |
| retry_success | Baseline | wait_woken | 2 | 408 | 204–204 |
| retry_success | Baseline | workflow_finished | 1 | 263 | 263–263 |
| retry_success | Baseline | workflow_started | 1 | 210 | 210–210 |
| retry_success | Full | execution_suspended | 2 | 518 | 259–259 |
| retry_success | Full | node_finished | 1 | 1075 | 1075–1075 |
| retry_success | Full | node_retrying | 2 | 604 | 302–302 |
| retry_success | Full | node_started | 3 | 618 | 206–206 |
| retry_success | Full | node_waiting | 2 | 412 | 206–206 |
| retry_success | Full | wait_woken | 2 | 1601 | 708–893 |
| retry_success | Full | workflow_finished | 1 | 263 | 263–263 |
| retry_success | Full | workflow_started | 1 | 210 | 210–210 |
| retry_success | Lifecycle | execution_suspended | 2 | 518 | 259–259 |
| retry_success | Lifecycle | node_finished | 1 | 1075 | 1075–1075 |
| retry_success | Lifecycle | wait_woken | 2 | 1601 | 708–893 |
| retry_success | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| retry_success | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| retry_success | Summary | execution_suspended | 2 | 518 | 259–259 |
| retry_success | Summary | wait_woken | 2 | 408 | 204–204 |
| retry_success | Summary | workflow_finished | 1 | 1052 | 1052–1052 |
| retry_success | Summary | workflow_started | 1 | 210 | 210–210 |
| terminal_failure | Baseline | execution_terminated | 1 | 263 | 263–263 |
| terminal_failure | Baseline | node_finished | 1 | 256 | 256–256 |
| terminal_failure | Baseline | node_started | 1 | 206 | 206–206 |
| terminal_failure | Baseline | workflow_started | 1 | 210 | 210–210 |
| terminal_failure | Full | execution_terminated | 1 | 263 | 263–263 |
| terminal_failure | Full | node_finished | 1 | 708 | 708–708 |
| terminal_failure | Full | node_started | 1 | 206 | 206–206 |
| terminal_failure | Full | workflow_started | 1 | 210 | 210–210 |
| terminal_failure | Lifecycle | execution_terminated | 1 | 263 | 263–263 |
| terminal_failure | Lifecycle | node_finished | 1 | 708 | 708–708 |
| terminal_failure | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| terminal_failure | Summary | execution_terminated | 1 | 685 | 685–685 |
| terminal_failure | Summary | workflow_started | 1 | 210 | 210–210 |
| wait_wake_timeout | Baseline | execution_suspended | 2 | 916 | 458–458 |
| wait_wake_timeout | Baseline | node_started | 2 | 412 | 206–206 |
| wait_wake_timeout | Baseline | node_waiting | 2 | 412 | 206–206 |
| wait_wake_timeout | Baseline | wait_timed_out | 1 | 208 | 208–208 |
| wait_wake_timeout | Baseline | wait_woken | 2 | 408 | 204–204 |
| wait_wake_timeout | Baseline | workflow_started | 1 | 210 | 210–210 |
| wait_wake_timeout | Full | execution_suspended | 2 | 916 | 458–458 |
| wait_wake_timeout | Full | node_started | 2 | 412 | 206–206 |
| wait_wake_timeout | Full | node_waiting | 2 | 412 | 206–206 |
| wait_wake_timeout | Full | wait_timed_out | 1 | 208 | 208–208 |
| wait_wake_timeout | Full | wait_woken | 2 | 1028 | 514–514 |
| wait_wake_timeout | Full | workflow_started | 1 | 210 | 210–210 |
| wait_wake_timeout | Lifecycle | execution_suspended | 2 | 916 | 458–458 |
| wait_wake_timeout | Lifecycle | wait_timed_out | 1 | 208 | 208–208 |
| wait_wake_timeout | Lifecycle | wait_woken | 2 | 1028 | 514–514 |
| wait_wake_timeout | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| wait_wake_timeout | Summary | execution_suspended | 2 | 916 | 458–458 |
| wait_wake_timeout | Summary | wait_timed_out | 1 | 208 | 208–208 |
| wait_wake_timeout | Summary | wait_woken | 2 | 992 | 204–788 |
| wait_wake_timeout | Summary | workflow_started | 1 | 210 | 210–210 |

## postgres

| Scenario | Baseline records / bytes | Full records / bytes | Lifecycle records / bytes | Summary records / bytes |
| --- | ---: | ---: | ---: | ---: |
| fanout_1 | 8 / 1868 | 8 / 3168 | 5 / 2550 | 2 / 1600 |
| fanout_32 | 70 / 16283 | 70 / 31192 | 36 / 24188 | 2 / 12858 |
| linear_160 | 322 / 74873 | 322 / 144759 | 162 / 111799 | 2 / 58602 |
| linear_40 | 82 / 19073 | 82 / 36513 | 42 / 28273 | 2 / 15022 |
| linear_5_adopted_trace | 12 / 2798 | 12 / 4979 | 7 / 3949 | 2 / 2324 |
| retry_success | 14 / 3292 | 14 / 5265 | 7 / 3631 | 6 / 2176 |
| terminal_failure | 4 / 935 | 4 / 1375 | 3 / 1169 | 2 / 883 |
| wait_wake_timeout | 9 / 2358 | 9 / 2975 | 5 / 2151 | 5 / 2115 |

### Records by event kind

Each cell is count, total bytes, and minimum–maximum bytes per record.

| Scenario | Profile | Event kind | Count | Total bytes | Bytes per record |
| --- | --- | --- | ---: | ---: | ---: |
| fanout_1 | Baseline | node_finished | 3 | 777 | 259–259 |
| fanout_1 | Baseline | node_started | 3 | 618 | 206–206 |
| fanout_1 | Baseline | workflow_finished | 1 | 263 | 263–263 |
| fanout_1 | Baseline | workflow_started | 1 | 210 | 210–210 |
| fanout_1 | Full | node_finished | 3 | 2077 | 691–693 |
| fanout_1 | Full | node_started | 3 | 618 | 206–206 |
| fanout_1 | Full | workflow_finished | 1 | 263 | 263–263 |
| fanout_1 | Full | workflow_started | 1 | 210 | 210–210 |
| fanout_1 | Lifecycle | node_finished | 3 | 2077 | 691–693 |
| fanout_1 | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| fanout_1 | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| fanout_1 | Summary | workflow_finished | 1 | 1390 | 1390–1390 |
| fanout_1 | Summary | workflow_started | 1 | 210 | 210–210 |
| fanout_32 | Baseline | node_finished | 34 | 8806 | 259–259 |
| fanout_32 | Baseline | node_started | 34 | 7004 | 206–206 |
| fanout_32 | Baseline | workflow_finished | 1 | 263 | 263–263 |
| fanout_32 | Baseline | workflow_started | 1 | 210 | 210–210 |
| fanout_32 | Full | node_finished | 34 | 23715 | 692–704 |
| fanout_32 | Full | node_started | 34 | 7004 | 206–206 |
| fanout_32 | Full | workflow_finished | 1 | 263 | 263–263 |
| fanout_32 | Full | workflow_started | 1 | 210 | 210–210 |
| fanout_32 | Lifecycle | node_finished | 34 | 23715 | 692–704 |
| fanout_32 | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| fanout_32 | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| fanout_32 | Summary | workflow_finished | 1 | 12648 | 12648–12648 |
| fanout_32 | Summary | workflow_started | 1 | 210 | 210–210 |
| linear_160 | Baseline | node_finished | 160 | 41440 | 259–259 |
| linear_160 | Baseline | node_started | 160 | 32960 | 206–206 |
| linear_160 | Baseline | workflow_finished | 1 | 263 | 263–263 |
| linear_160 | Baseline | workflow_started | 1 | 210 | 210–210 |
| linear_160 | Full | node_finished | 160 | 111326 | 690–704 |
| linear_160 | Full | node_started | 160 | 32960 | 206–206 |
| linear_160 | Full | workflow_finished | 1 | 263 | 263–263 |
| linear_160 | Full | workflow_started | 1 | 210 | 210–210 |
| linear_160 | Lifecycle | node_finished | 160 | 111326 | 690–704 |
| linear_160 | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| linear_160 | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| linear_160 | Summary | workflow_finished | 1 | 58392 | 58392–58392 |
| linear_160 | Summary | workflow_started | 1 | 210 | 210–210 |
| linear_40 | Baseline | node_finished | 40 | 10360 | 259–259 |
| linear_40 | Baseline | node_started | 40 | 8240 | 206–206 |
| linear_40 | Baseline | workflow_finished | 1 | 263 | 263–263 |
| linear_40 | Baseline | workflow_started | 1 | 210 | 210–210 |
| linear_40 | Full | node_finished | 40 | 27800 | 690–704 |
| linear_40 | Full | node_started | 40 | 8240 | 206–206 |
| linear_40 | Full | workflow_finished | 1 | 263 | 263–263 |
| linear_40 | Full | workflow_started | 1 | 210 | 210–210 |
| linear_40 | Lifecycle | node_finished | 40 | 27800 | 690–704 |
| linear_40 | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| linear_40 | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| linear_40 | Summary | workflow_finished | 1 | 14812 | 14812–14812 |
| linear_40 | Summary | workflow_started | 1 | 210 | 210–210 |
| linear_5_adopted_trace | Baseline | node_finished | 5 | 1295 | 259–259 |
| linear_5_adopted_trace | Baseline | node_started | 5 | 1030 | 206–206 |
| linear_5_adopted_trace | Baseline | workflow_finished | 1 | 263 | 263–263 |
| linear_5_adopted_trace | Baseline | workflow_started | 1 | 210 | 210–210 |
| linear_5_adopted_trace | Full | node_finished | 5 | 3476 | 693–704 |
| linear_5_adopted_trace | Full | node_started | 5 | 1030 | 206–206 |
| linear_5_adopted_trace | Full | workflow_finished | 1 | 263 | 263–263 |
| linear_5_adopted_trace | Full | workflow_started | 1 | 210 | 210–210 |
| linear_5_adopted_trace | Lifecycle | node_finished | 5 | 3476 | 693–704 |
| linear_5_adopted_trace | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| linear_5_adopted_trace | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| linear_5_adopted_trace | Summary | workflow_finished | 1 | 2114 | 2114–2114 |
| linear_5_adopted_trace | Summary | workflow_started | 1 | 210 | 210–210 |
| retry_success | Baseline | execution_suspended | 2 | 518 | 259–259 |
| retry_success | Baseline | node_finished | 1 | 259 | 259–259 |
| retry_success | Baseline | node_retrying | 2 | 604 | 302–302 |
| retry_success | Baseline | node_started | 3 | 618 | 206–206 |
| retry_success | Baseline | node_waiting | 2 | 412 | 206–206 |
| retry_success | Baseline | wait_woken | 2 | 408 | 204–204 |
| retry_success | Baseline | workflow_finished | 1 | 263 | 263–263 |
| retry_success | Baseline | workflow_started | 1 | 210 | 210–210 |
| retry_success | Full | execution_suspended | 2 | 518 | 259–259 |
| retry_success | Full | node_finished | 1 | 1063 | 1063–1063 |
| retry_success | Full | node_retrying | 2 | 604 | 302–302 |
| retry_success | Full | node_started | 3 | 618 | 206–206 |
| retry_success | Full | node_waiting | 2 | 412 | 206–206 |
| retry_success | Full | wait_woken | 2 | 1577 | 696–881 |
| retry_success | Full | workflow_finished | 1 | 263 | 263–263 |
| retry_success | Full | workflow_started | 1 | 210 | 210–210 |
| retry_success | Lifecycle | execution_suspended | 2 | 518 | 259–259 |
| retry_success | Lifecycle | node_finished | 1 | 1063 | 1063–1063 |
| retry_success | Lifecycle | wait_woken | 2 | 1577 | 696–881 |
| retry_success | Lifecycle | workflow_finished | 1 | 263 | 263–263 |
| retry_success | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| retry_success | Summary | execution_suspended | 2 | 518 | 259–259 |
| retry_success | Summary | wait_woken | 2 | 408 | 204–204 |
| retry_success | Summary | workflow_finished | 1 | 1040 | 1040–1040 |
| retry_success | Summary | workflow_started | 1 | 210 | 210–210 |
| terminal_failure | Baseline | execution_terminated | 1 | 263 | 263–263 |
| terminal_failure | Baseline | node_finished | 1 | 256 | 256–256 |
| terminal_failure | Baseline | node_started | 1 | 206 | 206–206 |
| terminal_failure | Baseline | workflow_started | 1 | 210 | 210–210 |
| terminal_failure | Full | execution_terminated | 1 | 263 | 263–263 |
| terminal_failure | Full | node_finished | 1 | 696 | 696–696 |
| terminal_failure | Full | node_started | 1 | 206 | 206–206 |
| terminal_failure | Full | workflow_started | 1 | 210 | 210–210 |
| terminal_failure | Lifecycle | execution_terminated | 1 | 263 | 263–263 |
| terminal_failure | Lifecycle | node_finished | 1 | 696 | 696–696 |
| terminal_failure | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| terminal_failure | Summary | execution_terminated | 1 | 673 | 673–673 |
| terminal_failure | Summary | workflow_started | 1 | 210 | 210–210 |
| wait_wake_timeout | Baseline | execution_suspended | 2 | 916 | 458–458 |
| wait_wake_timeout | Baseline | node_started | 2 | 412 | 206–206 |
| wait_wake_timeout | Baseline | node_waiting | 2 | 412 | 206–206 |
| wait_wake_timeout | Baseline | wait_woken | 2 | 408 | 204–204 |
| wait_wake_timeout | Baseline | workflow_started | 1 | 210 | 210–210 |
| wait_wake_timeout | Full | execution_suspended | 2 | 916 | 458–458 |
| wait_wake_timeout | Full | node_started | 2 | 412 | 206–206 |
| wait_wake_timeout | Full | node_waiting | 2 | 412 | 206–206 |
| wait_wake_timeout | Full | wait_woken | 2 | 1025 | 511–514 |
| wait_wake_timeout | Full | workflow_started | 1 | 210 | 210–210 |
| wait_wake_timeout | Lifecycle | execution_suspended | 2 | 916 | 458–458 |
| wait_wake_timeout | Lifecycle | wait_woken | 2 | 1025 | 511–514 |
| wait_wake_timeout | Lifecycle | workflow_started | 1 | 210 | 210–210 |
| wait_wake_timeout | Summary | execution_suspended | 2 | 916 | 458–458 |
| wait_wake_timeout | Summary | wait_woken | 2 | 989 | 204–785 |
| wait_wake_timeout | Summary | workflow_started | 1 | 210 | 210–210 |
