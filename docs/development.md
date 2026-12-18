# Development and releases

[MPBlazeBase](../README.md) · [Getting Started](getting-started.md) · [User Guide](user-guide.md) · [Acceptance plan](test-plan/TP-001-acceptance.md)

Run Make from the root of a Git checkout. The registry archive contains the library, tests and guides. The [Makefile](https://github.com/aliaksandr-master/mpblazebase/blob/main/Makefile) and workflow scripts live in the repository.

| When | Command | Result |
|---|---|---|
| First checkout | `make help`, then `make doctor` | List targets and check local prerequisites |
| Editing | `make dev` | Check all targets without linking |
| Running a focused test | `make test-integration FILTER=reopen` | Run matching integration tests and inspect the count |
| Before committing | `make fmt`, then `make check` | Apply formatting, run local checks and review the diff |
| Before merging or in CI | `make ci` | Run the full offline suite including coverage |
| Changing shard placement or scheduling | `make bench-scale SCALE_ROWS=1000000` | Repeat with 10000000 and 100000000 for [scale qualification](performance-plan.md#shard-scale-run) outside the default suite |
| Changing index reuse or queue scheduling | `make bench-selective bench-ingestion` | Compare first use, repeated reads and the durable barrier |
| Changing client cursors or columns | `make conformance bench-python bench-node` | Check old peer support, cancellation, first page and full iteration |
| Changing the read or write path | `make bench-all` | Compare workloads on the same host |
| Preparing a release | `make release-check` | Run CI, benchmarks, archive tests and `make client-check` |
| Rehearsing with crates.io | `make publish-dry-run` | Repeat release checks and run Cargo's online dry run |
| Shipping an approved version | `make publish VERSION=X.Y.Z` | Verify the pushed commit, run all release checks, upload and verify |

The larger targets include their prerequisites. Pick the last stage you need. Run one Make process at a time in a checkout. Running `make` alone prints help.

## Local tools

- Use GNU Make 3.81 or later, Bash, Git, a native C compiler and a local APFS or ext4 directory for the checkout, build output and temporary files.
- Keep the [pinned Rust toolchain](https://github.com/aliaksandr-master/mpblazebase/blob/main/rust-toolchain.toml) with rustfmt, Clippy and LLVM tools available locally. The minimum-version check also uses Rust 1.100.0. Use the native host target.
- Populate the Cargo cache for [Cargo.lock](../Cargo.lock) and the local RustSec database before offline work. Have cargo-nextest, cargo-llvm-cov, cargo-deny, cargo-audit and cargo-mutants available on PATH.
- For a full release, prepare the [Python runtime](#python-workflow) and [Node.js runtime](#nodejs-workflow) separately. Neither is required for Rust-only CI.
- The workflow uses ShellCheck, shfmt, Perl, jq, curl, shasum tar and standard Unix utilities. `make doctor` checks tool discovery and locked metadata. It does not install tools, refresh advisories or test registry credentials.

Normal builds and checks run offline with frozen dependencies. Missing tools, cache entries or advisory data require separate provisioning. Only publication, its online rehearsal and registry verification need network access.

## Build and run

`make build` builds debug artifacts. `make dist` builds optimized artifacts with thin LTO and overflow checks. Both include the library, CLI and examples. The default output directories are `target/debug` and `target/dist`.

```sh
make example-table ROOT=trades
make route ROOT=trades NS=0
make example FILE='local trades.mpart'
make inspect FILE='local trades.mpart'
make check-file FILE='local trades.mpart'
```

The example requires a new path and defaults to `trades.mpart`. Inspection reads metadata. File verification scans the committed prefix. See [diagnostics](user-guide.md) for recovery advice. `make check` checks the project.

## Verification

| Target after `make` | Scope |
|---|---|
| `fmt`, `fmt-check` | Rewrite Rust and shell sources, or check them without rewriting. The check also detects whitespace errors in the tracked diff against HEAD. |
| `clippy` | All targets and features, warnings denied, including all and pedantic lint groups, debug macros, unfinished code, unwrap and expect. Tests have exemptions for unwrap and debug macros. |
| `scripts`, `links` | ShellCheck, Perl syntax, equivalent agent instructions and local inline Markdown links with simple heading anchors |
| `lint` | Formatting checks, Clippy, scripts and links |
| `test-unit`, `test-integration` | Library tests or API, durable storage, CLI and I/O suites. Optional `FILTER` is a substring. A zero-match filter can succeed. |
| `test-doc`, `test`, `test-dist` | Doctests alone, doctests plus all debug targets, or all optimized targets |
| `docs` | Rustdoc including private items with warnings denied, under `target/doc` |
| `deny`, `audit` | [Dependency policy](https://github.com/aliaksandr-master/mpblazebase/blob/main/deny.toml) and a local RustSec lockfile audit. Audit denies warnings and skips the online yanked check. Results depend on database freshness. |
| `test-workflow` | Exercise release controls with simulated Git and registry operations |
| `check` | Development compile, lint, test, docs, deny, audit and workflow tests |
| `msrv`, `nextest` | Compile all targets on minimum Rust, or run the independent test runner |
| `coverage` | Require 95% lines overall and per file, plus 95% functions and regions overall for library and CLI. Excludes tests and examples. No branch threshold. |
| `smoke` | Compile and run Rust snippets from both guides, compare debug and dist files with the golden fixture and cross-read them with the CLI |
| `ci` | Check, MSRV, nextest, coverage, dist build, optimized tests and smoke |

Run `make mutants FILTER='pattern'` for a source regex or `make mutants` for the whole crate. This optional, slow analysis temporarily mutates files **in place**. Start from a clean checkout, stop other writers and inspect the diff after an interruption. Reports go under `target/mutants.out`. To restrict source discovery as well, pass a quoted path glob, for example `make mutants MUTANT_FILE='src/engine/{conditions,ranking}.rs' FILTER=compare`. Use the file filter to avoid unrelated field mutations on tool versions that include them despite a regex.

## Performance

For replacement changes run `make test-integration FILTER=replacement` and `make test-integration FILTER=versioned`. Use `make example-replacement FILE=prices.mpart` on a fresh path, then `make check-file FILE=prices.mpart`. Run `make bench-replacement` for [skewed writes and late revisions](stages/1.5.0.md#measurements).

For [conditional writes](stages/1.6.0.md) run `make test-integration FILTER=mutations` and `make test-unit FILTER=engine::changes`. On a fresh path run `make example-mutations FILE=corrections.mpart` followed by `make check-file FILE=corrections.mpart`. Use `make bench-mutations` for repeated point and range reads before and after mutations. Compare page sizes as well as timings.

For [online compaction](stages/1.7.0.md), run `make test-integration FILTER=compaction` and `make test-unit FILTER=engine::maintenance`. Exercise both banks with the [maintenance commands](user-guide.md#compact-a-partition). Use `make bench-compaction` to compare foreground p99 with and without a competing merge. Record the worker outcome and manual rewrite cost separately.

For [sealed partitions](stages/1.8.0.md), use `make test-integration FILTER=sealing`, `make test-integration FILTER=routing::archive` and `make test-unit FILTER=engine::seal`. Run `make example-sealing FILE=archive.mpart` on a fresh path and `make verify-file FILE=archive.mpart`. Use `make bench-sealing` for cold active reads, finalization, verified reopen and indexed archive scans. Compare allocated blocks and file length separately.

For [alternative access paths](stages/1.9.0.md), run `make test-integration FILTER=paths` and `make test-unit FILTER=projection`. Run `make example-paths FILE=quotes.mpart` on a fresh path, then `make check-file FILE=quotes.mpart` to verify the optional row references. Run `make bench-paths` to measure the initial verification and repeated queries separately.

For [parallel scans](stages/1.10.0.md), run `make test-integration FILTER=parallel` and `make test-unit FILTER=pipeline`. Use `make example-parallel FILE=parallel.mpart` on a new path, then `make check-file FILE=parallel.mpart`. Expect 64 dictionary pages. Run `make bench-parallel` for complete scans, cancellation and price comparisons. To verify NEON on Apple Silicon, inspect `compare_blocks` in `otool -tvV target/dist/examples/parallel` after linking. Check for `cmgt.2d`. Compiler output can vary.

For [parameterized views](stages/1.11.0.md) run `make test-unit FILTER=named` and `make test-integration FILTER=named`. Exercise the [CLI](features/19-maintenance.md#implemented-behavior) with `make example-views FILE=prices.mpart VIEWS=views.toml` and `make explain-view FILE=prices.mpart VIEWS=views.toml NAME=above_price`. Run `make bench-views` to separate parsing, binding and argument costs from query execution.

For [streaming aggregates](stages/1.12.0.md) run `make test-unit FILTER=reduction`, `make test-unit FILTER=rollup` and `make test-integration FILTER=aggregates`. Run `make example-aggregates FILE=totals.mpart VIEWS=totals.toml` with new paths. Use `make bench-aggregates` to check exact count, full scan and partial state merges. Compare `peak_state_bytes` separately from process memory.

For [compiled views](stages/1.13.0.md) run `make test-unit FILTER=named`, `make test-integration FILTER=codegen` and `make smoke`. The [consumer check](../scripts/compiled.sh) compares CLI and build script bytes, changes a filter and compiles the result with warnings denied. Run `make bench-codegen` to separate generation, compilation, validation, binding and scan costs. Use `make codegen FILE=quotes.mpart VIEWS=views.toml NAMES="above_price totals"` to emit Rust on stdout.

For [materialized results](stages/1.14.0.md) run `make test-unit FILTER=saved`, `make test-unit FILTER=ledger` and `make test-integration FILTER=materialized`. Check the [example](../clients/rust/examples/materialized.rs) with `make example-materialized FILE=saved.mpart VIEWS=saved.toml`. Use `make bench-materialized` to compare the same warmed snapshots and measure extra write traffic.

For [schema transfers](stages/1.15.0.md), run `make test-unit FILTER=transfer`, `make test-unit FILTER=evolution`, `make test-unit FILTER=projected` and `make test-integration FILTER=evolution`. Compare `make bench-evolution` before and after changes to frame copying or sync. Use `make example-evolution ROOT=fees` and the [schema commands](user-guide.md#change-a-day-schema) to exercise preview and publication in an isolated new directory.

After queue, journal or shutdown changes run `make test-integration FILTER=ingestion` and `make example-ingestion FILE=queued.mpart` on a new file. Use `make force-sync SOCKET=/absolute/private/control.sock` only with a running owner that enabled the socket. Compare the final durable interval in `make bench-ingestion` against the [reference workload](stages/1.4.0.md#measurements).

Run `make example-compression FILE=grouped.mpart` on a new path and `make check-file FILE=grouped.mpart` to inspect the actual codecs. Run `make bench-compression` after changing page layout, compression or decoding. Compare sizes and timings only after both logical hashes match. See the [benchmark protocol](stages/1.3.0.md#measurements).

For the [client batch extension](stages/1.19.0.md) run `make test-python test-node conformance`, compare `make bench-python bench-node` and verify [previous adapters](../clients/conformance/README.md#previous-adapters). For [local sharding](stages/1.20.0.md) run `make test-unit FILTER=table::shards`, `make example-shards ROOT=venues` with a new path and `make bench-shards`. For [parallel reads](stages/1.21.0.md) and [OHLCV](stages/1.21.0.md#shard-ohlcv) use `make test-unit FILTER=table::shards::read` before `make example-shard-queries`. Run `make bench-shard-queries` for nine paired samples of each workload. Compare opened files, scanned rows, merged rows and partial-state bytes before comparing latency. Follow the [comparison protocol](performance-plan.md#comparison-protocol) for release qualification.

Use `make example-selective` for lookups, time filters and projected prices. Run `make bench-selective` for batched lookups and cold, warm and full projection. Use `make bench-routing` to compare two direct partitions with daily routing. Use `make bench` for strict append, reopen, validation and scans. Use `make bench-stream` for first-batch latency and throughput, `make bench-catalog` for the CPU experiment, and `make bench-io` for the ignored CPU and storage controls. `make bench-all` runs them serially. Compare medians under the [same workload and cache conditions](stages/1.0.0.md#paired-performance-measurements). These commands report timings without a pass threshold for speed.

## Release procedure

Use `dev` for ongoing work and `main` for releases. Push reviewed development commits to `origin/dev` with approval. Keep the [backlog](performance-plan.md#backlog) unversioned until a substantial series of commits delivers a coherent improvement. For example, route pruning, ordered merge and OHLCV make one shard query workflow. A commit count alone does not establish release readiness.

1. Review the cumulative diff and commit log since the last **published** crate. Check the registry and release record first. A version in Git can still be unpublished. Record the user benefit, compatibility, benchmarks, tests and remaining limitations in the README, guides and stage notes. Run `make ci` on the combined work. Defer a release with no meaningful change for users.
2. Select one version for the batch. Check `make version` on clean `dev`. If the selected version is already prepared and unpublished, keep it. Otherwise run `make bump VERSION=X.Y.Z` with a higher stable version, for example `make bump VERSION=1.0.1` after 1.0.0. This explicitly updates the manifest and asks Cargo to refresh the local package entry offline. Review `git diff -- Cargo.toml Cargo.lock`. Stop on any failure and inspect both files. Only the package version should change in each.
3. Run `make package` for a quick archive check or `make publish-dry-run` for the full rehearsal. Both support local edits and isolate intermediate package builds under `target/registry` so workspace tests use the current source. Packaging compares required files, runs all targets and doctests from the extracted archive and prints the SHA-256. A preview from a changed checkout can differ from the final archive.
4. Commit any version change separately on `dev`. Push the candidate to `origin/dev` with approval. Review the complete batch against `main` and run `make release-check` on the candidate. After approval, merge the tested `dev` revision into `main` and push `main`. Resolve any divergence on `dev` and retest before merging. Make never commits, tags or pushes. Confirm the new version is available and the local Cargo credential provider has permission to publish to crates.io. Keep tokens out of commands and logs.
5. On clean local `main`, run **`make publish VERSION=X.Y.Z`** with the exact version on the command line. This is the only upload command. Keep exclusive control of the checkout and build directories throughout publication. Cargo repacks the source on upload. The last file list comparison detects new ignored inputs up to that check but cannot exclude concurrent writes during repacking. It pins HEAD, compares with live `origin/main`, repeats the offline release suite, compares packaged sources with Git blobs, rehearses the upload and checks the archive digest and source again. A successful upload is followed by a crates.io metadata and checksum check.
6. Retain the printed digest and `target/registry/target/package/mpblaze-base-X.Y.Z.crate`. If upload status is uncertain, use `make verify-publish VERSION=X.Y.Z` from that checkout before rebuilding. This checks the name, version, Apache-2.0 license, non-yanked status and SHA-256 against the local archive. Registry visibility can lag. Check the registry before retrying. An uploaded version cannot be overwritten.
7. Record the published version, commit and verified digest. Sync `dev` with the released `main` before starting the next batch. Keep subsequent work on `dev` until the next release review.

The crate and both client archives include the root `LICENSE` and `NOTICE`. The client package checks compare both files with the originals. Run `make test-workflow` to test branch restrictions, version checks, license metadata and missing attribution without contacting the registry. For older MIT packages use the verification scripts from their release commit.

Verified: see the [workflow checks](#verification) | Assumptions: native toolchain and local storage | Check before sharing: release version, source commit and archive digest

For [coordinated writers](stages/1.16.0.md), use `make test-unit FILTER=coordinated` and `make test-integration FILTER=coordinated_processes`. Run `make example-coordinated ROOT=writers` once on a short new path. Run `make bench-coordinated` with the machine idle and compare batch admission, one and two producers, barriers and drained handoff separately.

## Python workflow

The optional [Python package](../clients/python/README.md) requires a project `.venv` with uv-managed CPython 3.12.14 and an existing uv executable. No third-party Python packages are needed. Commands run offline with `uv run --no-sync python -B -P -W error`. The runtime check verifies the interpreter before tests. Run from the repository root with assertions enabled.

| When | Command | Result |
| --- | --- | --- |
| Edit Python | `make lint-python` | Compile all sources, treating warnings as errors |
| Edit worker or client | `make test-python` | Native worker, unit tests, 95% executable lines per module and both file directions |
| Check cost | `make bench-python` | Native read, small round trip, transport, encode, decode and full path |
| Try an application | `make example-python` | Temporary file, durable insert and fresh reader |
| Distribute locally | `make package-python` | Import and test the source zip against the dist worker |

`make coverage-python` traces executable lines in the package, including worker threads, using CPython line events and code objects. `make client-core` builds only the optimized Rust executable and fixture under `target/dist`. `make check` and `make ci` keep the Rust workflow independent. `make release-check` and `make publish` require `make client-check` and include adapter sources in the Cargo archive. Publication goes to crates.io only.

## Node.js workflow

Use an existing Node.js 24.21.0 executable. Set the environment variable `NODE` to its absolute path before running Make if the default `node` differs. The [ESM client](../clients/nodejs/README.md) uses built-in modules only. No package manager, installation step or TypeScript compiler is required to run it.

| When | Command | Result |
| --- | --- | --- |
| Edit JavaScript | `make lint-node` | Verify Node version and syntax |
| Edit codec or transport | `make test-node` | Test with GC enabled and enforce 95% lines, functions and branches in the client |
| Try a complete update | `make example-node` | Insert an exact value, patch with a token and reopen |
| Compare runtime costs | `make bench-node` | Native work, transport, conversion, retained buffers and event-loop delay |
| Distribute locally | `make package-node` | Compare extracted sources and run the example from the archive |
| Change any shared contract | `make conformance` | Reopen files across Rust, Python and Node.js and verify writes and rejected retries |
| Validate all adapters | `make client-check` | Both language suites, archives, examples, benchmarks and cross-reader matrix |

`make coverage-node` is the test target behind `make test-node`. Run `make conformance` with both runtimes available. These checks are included in `make release-check`. Rust-only and Python-only targets do not invoke Node.js. The Node archive is a local source distribution. No upload to a JavaScript registry is part of `make publish`.

## Compare local engines

Run `make bench-compare ROWS=8192 SAMPLES=101 BASELINE_CRATE=/path/to/mpblaze-base-1.21.0.crate` from the checkout with the [Python runtime](#python-workflow) and its standard sqlite3 module. Keep the matching unpacked directory next to the trusted archive. The default looks in `target/mpb-release-main/target/registry/target/package`. The runner checks the archived SHA-256 against `c2133436f6e117929664f222802460141e59183bb6d1208cd05985a451c48b0c` and compares its members with the extracted sources. Both builds use isolated offline Cargo targets. No SQLite dependency enters the core.

Use 2,048 to 250,000 rows and 1 to 10,000 samples. Use at least 101 for exploratory tails. Leave room under `target` for two builds and scratch files. The [local comparison](performance-plan.md#local-comparison) explains time boundaries, resource accounting and limitations. This optional target needs a separately retained published artifact and runs outside `release-check`. Run `make test-unit FILTER=engine::memory`, `make test-unit FILTER=shards::read` and `make test-integration FILTER=another_process_reads` to isolate failures.
