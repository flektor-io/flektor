# RFC PERF-06 · Limit sorting during volatile timer bursts

**Implemented and measured · Runtime volatile queue · Scheduled work only**

## Existing ordering

[QueueState::select_due](../../engine/runtime/src/local/volatile/job_queue.rs) at lines 320–380
first removes aged ready jobs. It then collects all due execution keys from the deadline
index and sorts them into admission order. `next_due_execution` merges that list with
immediate executions. Within each visited execution, `due_sequences` collects and sorts
all due scheduled sequence numbers before merging with immediate sequences up to the limit.

The immediate-only branch already takes a bounded prefix. The age key uses
`due_at.unwrap_or(queued_at)`, so a future timer is beyond a normal age cutoff.
Do not attribute repeated scans of future timers to this path. A storm old enough to fill
the entire batch in the age phase also bypasses the proposed optimization.

With E due executions and Dⱼ due timers in each visited queue, sorting has worst-case cost
O(E log E + Σ Dⱼ log Dⱼ) plus prefix collection and index operations. A limit of one still
allows all E keys or all D₁ sequences to be collected. The diagnostic increment by selected
sequence count does not measure all candidate comparisons. Repeated small drains can revisit
a shrinking backlog until aging changes the branch.

## Decision

After the age phase, let L be remaining slots. Select only the smallest L execution keys
in admission order and the smallest remaining L sequences per visited queue. Each distinct
due execution offers at least one job while selection holds the queue state. Thus a key
ranked beyond L cannot contribute, even if some earlier executions also have immediate
jobs. Merge equal execution keys once. Retain the existing ordering for age ties.

Compare partitioning a collected prefix then sorting its first L elements against a bounded
max-heap of borrowed keys. Partitioning targets O(E + L log L) work with O(E) temporary
storage. The heap targets O(E log(L+1)) with O(L) storage. Apply the same analysis to Dⱼ.
Specialize L=1 to a minimum scan. Keep full sorting when most entries are requested.
Neither alternative removes the linear scan. Consider a maintained ready index only after
measuring repeated drains, manual clock reversal and insertion costs.

## Acceptance

Extend [differential tests](../../engine/runtime/src/local/volatile/job_queue/differential_tests.rs)
against the [reference queue](../../engine/runtime/src/local/volatile/job_queue/legacy_reference.rs).
Compare ordered deliveries and residual state after each operation, including cancellation,
equal deadlines, mixed immediate jobs, a zero limit, clock changes and age boundaries.
Use one execution with many timers and many executions with one timer, with limits 1, 8,
64 and the full backlog. Randomize deadline order relative to admission. Count due keys
read, comparisons, temporary bytes and lock duration separately from delivered jobs.
Require improved small-batch burst latency with unchanged credits, capacity and starvation
behavior. Reject any material slowdown in immediate-only or full-batch controls.

## Implementation record

After the age phase, the queue now retains at most the remaining batch size of due execution
keys and due sequence numbers. For limits below 512 it uses a bounded max-heap and sorts the
retained prefix; for larger limits it collects and sorts the full due set. Immediate jobs are
merged with the retained scheduled prefix in arrival order. This preserves the first `L`
eligible execution keys and each queue's first `L` eligible sequences while using O(L)
temporary selection state for small batches. The existing age-first path is unchanged.

`entries_examined` now counts all due timer keys scanned and due sequences considered, in
addition to aged-ready candidates. A deterministic probe with 128 due executions and limit 1
reports 129 candidates: the 128-key scan plus the one selected execution's timer scan.
The 600-seed differential test (240 queue operations per seed) matches the pre-index reference;
an additional 1/8/64/200/512-limit differential covers both 180 executions with one timer each and
180 timers on one execution. Future-timer and queue-shape probes also pass.

### Measurements

`measure_due_selection_against_a_full_sort` compares the previous full sort of cloned keys with the
bounded selection on the same index: one timer per execution, random deadlines, 101 alternating
samples per cell. Linux x86_64 container on Windows 11, rustc 1.100.1, Release without LTO. Median
microseconds to select the due executions of one batch:

| Due executions | Limit 1 (default) | Limit 8 | Limit 32 | Limit 64 | Limit 256 | Limit 1,024 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 128 | 5.1 → 1.6 | 5.1 → 1.8 | 5.1 → 2.8 | 5.0 → 4.0 | 4.7 → 5.4 | 4.7 → 5.3 |
| 1,024 | 53 → 13 | 53 → 14 | 53 → 15 | 53 → 18 | 53 → 32 | 49 → 68 |
| 8,192 | 750 → 139 | 748 → 137 | 744 → 145 | 747 → 149 | 761 → 189 | 800 → 359 |

The table always uses the heap. It led to two changes:

- The candidates are now borrowed, and only the selected keys are copied. With cloned candidates the
  selection took 454 µs instead of 139 µs for 8,192 due executions and limit 1.
- The cutoff for the full sort moved from 64 to 512. The heap is slower only when the limit is close
  to the number of due executions, by about 1 µs for 128 of them.

The selection holds the queue lock, so these times are also the lock time that it adds to each
delivery during a burst. A burst through a complete Host was not measured.
