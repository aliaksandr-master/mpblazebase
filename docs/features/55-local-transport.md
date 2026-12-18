# Negotiated buffer transport

[Roadmap](../../README.md) · [1.21.0](../stages/1.21.0.md) · [Performance backlog](../performance-plan.md#backlog) · [Bindings](21-bindings.md) · [Ordered columns](50-column-buffers.md)

## Decision

**Shared memory deferred.** The 1.21.0 worker and both adapters use private pipes. Only the [streaming operations](49-stream-pages.md#session-protocol) are negotiated. No shared buffer, operating-system handle or external lease crosses the boundary. Earlier peers continue using existing requests. There is no automatic replay of a failed continuation or write.

The largest projected page left 140 µs outside the worker in Python and 273 µs in Node.js in the run below. These intervals include the transport, scheduling, allocations, validation and iteration. With eight small pages, Node.js spent more time outside the worker than in it. The measurements do not identify copying as the dominant cost, and show no repeatable advantage for a shared mapping. Keep pipes until a prototype demonstrates a benefit against the same column workload and isolates stale, cancelled and crashed consumers.

## Measurement

Run [`make bench-python`](../../clients/python/bench.py) and [`make bench-node`](../../clients/nodejs/bench.mjs). One local development run based on `208029d` with these changes, Apple M5 Max, Darwin 27.2.0 arm64, local APFS, Rust 1.100.1 dist, CPython 3.12.14 and Node.js 24.21.0. The input has 8,192 ordered Trade rows in one frame, all prices present. One worker, repeated warm reads, uncontrolled OS cache and concurrent machine load. Each size alternates 101 first-page reads with early exit and 101 full iterations. Both adapters compare the returned IDs and prices to rows outside the timed interval.

The table covers projected IDs and nullable prices. Times are microseconds. The worker interval starts inside the Rust handler and ends after encoding the page. The remainder is the median of each full iteration minus its summed worker intervals. Independently computed medians may not add up. Throughput uses the full median. RSS is the cumulative client-process high water mark in MiB, including earlier workloads. Worker RSS, device I/O, CPU time and kernel copy counts were unavailable.

| Client | Page cap | First / with close | Full median / p95 / p99 | Worker / remainder | Million rows/s | RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Python | 1024 | 364 / 393 | 608 / 916 / 1139 | 328 / 258 | 13.47 | 32.2 |
| Python | 4096 | 460 / 516 | 556 / 766 / 985 | 348 / 198 | 14.74 | 32.2 |
| Python | 8192 | 484 / 490 | 471 / 626 / 661 | 318 / 140 | 17.39 | 32.2 |
| Node.js | 1024 | 408 / 459 | 852 / 1319 / 1673 | 345 / 484 | 9.61 | 162.1 |
| Node.js | 4096 | 539 / 650 | 754 / 2907 / 3988 | 360 / 377 | 10.87 | 263.7 |
| Node.js | 8192 | 680 / 681 | 649 / 2242 / 3015 | 335 / 273 | 12.62 | 265.3 |

At 8,192 rows with all fields, column iteration took 504 µs in Python and 647 µs in Node.js. The collecting row API took 6,398 and 1,576 µs respectively (11 samples). This compares complete API workflows, including different validation strategies and materialization costs. Node.js p99 for 4,096-row pages with timestamps reached 12,635 µs. A 101-sample tail is exploratory and sensitive to scheduling. No default changes follow from this run.

## Copy and lifetime accounting

- The native frame loader borrows compatible columns and converts incompatible layouts once per frame. The worker copies selected values into bounded page arrays once and writes each column once into the owned reply. Validity is rebased and null coefficients are normalized.
- The 8,192-row projected reply uses 197,656 payload bytes versus 263,192 with timestamps. Splitting into eight pages adds 168 payload bytes plus seven more MPR2 envelopes and continuation requests.
- Python reads one bytes owner per page. Node.js copies each incoming payload fragment once into one reply Buffer. Both clients expose views with zero additional payload copies on aligned little-endian hosts. A conversion fallback copies each incompatible 64-bit column into owned native storage. Runtime I/O buffering and kernel copies are uninstrumented.
- For one full page, Python tracemalloc reported 264,277 retained bytes for columns and 1,960,516 for the collected rows. The Node.js heap and ArrayBuffer delta averaged 268,864 and 1,408,341 bytes respectively across eight retained results after GC. These figures describe retained storage, not total allocation counts. At each size, zero of 16 sampled Node.js buffers remained reachable after early exit and GC. [Pin tests](../../src/engine/host/stream.tests.rs) verify release independently of client GC.

[Python protocol tests](../../clients/python/test_client.py) and [Node.js transport tests](../../clients/nodejs/transport.test.mjs) exercise short replies from a failed worker and malformed lengths. [Native cursor tests](../../src/engine/host/stream.tests.rs) exercise stale tokens and cancellation. A future mapping must additionally prove stale-lease isolation, safe reclamation across peer crashes and explicit opt-in before deployment.

Verified: local pipes and ordered Trade column measurements | Assumptions: cooperative local peers | Check before sharing: independent target runs and any future mapped transport.

## Managed batch reassessment

The [file experiments](../stages/managed-reads.md) change neither pipe framing nor client ownership. The [comparison](../performance-plan.md#local-comparison) measures native files and SQLite. It supplies no evidence about client copy time. The existing pipe measurements still include scheduling, conversion and validation. Keep private pipes until a paired prototype isolates transfer cost, shows repeatable end-to-end benefit and proves bounded lease reclamation after cancellation, stale handles and either peer crashing. A sealed file mapping would not establish any of these properties.
