# GNU Make 3.81+. Serialize writers to shared Cargo build directories.
.DEFAULT_GOAL := help
.NOTPARALLEL:
SHELL := /bin/bash
export RUSTUP_AUTO_INSTALL := 0
export RUSTUP_TOOLCHAIN := $(shell awk -F '"' '/^channel *=/ {print $$2}' rust-toolchain.toml)
export CARGO_NET_OFFLINE := true
export NEXTEST_DISABLE_UPDATE_CHECK := 1
export RUSTDOCFLAGS := -D warnings
export RUSTFLAGS := -Dwarnings
export FILE ?= trades.mpart
export ROOT ?= trades
export NEXT ?= next.toml
export NS ?= 0
export VIEWS ?= views.toml
export NAME ?= above_price
export NAMES ?= $(NAME)
export SOCKET ?= control.sock
ifneq ($(origin APPLY),command line)
override APPLY := 0
endif
export APPLY
export MUTANT_FILE ?=
export FILTER ?=
export SCALE_ROWS ?= 1000000
export VERSION ?=
ifneq ($(filter publish bump,$(MAKECMDGOALS)),)
ifneq ($(origin VERSION),command line)
$(error Pass VERSION=X.Y.Z on the command line)
endif
endif
override LOCKED := --locked --offline --frozen
override WORKSPACE := $(LOCKED) --workspace --all-features

ifneq ($(filter publish bump fmt mutants,$(MAKECMDGOALS)),)
ifneq ($(words $(MAKECMDGOALS)),1)
$(error Run publish, bump, fmt or mutants as a single goal)
endif
endif

.PHONY: help doctor version dev build dist fmt fmt-check clippy lint scripts links example-table route bench-routing example-shards bench-shards example-shard-queries bench-shard-queries example-selective bench-selective \
	check test test-unit test-integration test-doc test-dist nextest coverage \
	deny audit docs msrv smoke example inspect check-file ci bench bench-stream \
	bench-catalog bench-io bench-all example-compression bench-compression mutants package release-check publish-dry-run \
	publish verify-publish bump test-workflow example-ingestion bench-ingestion force-sync owner-status example-replacement bench-replacement example-mutations bench-mutations \
	example-compaction bench-compaction analyze compact optimize defragment \
	example-sealing bench-sealing seal verify-file example-paths bench-paths example-parallel bench-parallel example-views bench-views example-aggregates bench-aggregates example-codegen bench-codegen example-materialized bench-materialized example-evolution bench-evolution example-coordinated bench-coordinated schema-diff migrate rebuild codegen explain-view

help: ## Show entry points. See docs/development.md for details
	@awk -F ':.*## ' '/^[a-z][a-z-]*:.*## / {printf "  %-20s %s\n", $$1, $$2}' Makefile

doctor: ## Check local tools without installing anything
	@for tool in cargo rustc rustfmt cargo-clippy cargo-nextest cargo-deny cargo-audit \
		cargo-llvm-cov cargo-mutants git jq perl curl shasum shellcheck shfmt tar; do \
		command -v "$$tool" || { echo "Missing $$tool" >&2; exit 1; }; done
	@rustc --version
	@rustc +1.100.0 --version
	@cargo llvm-cov --version
	@cargo metadata $(LOCKED) --format-version 1 >/dev/null

version: ## Print the Cargo package version
	@bash scripts/release.sh version

dev: ## Fast compile check for every target
	cargo check $(WORKSPACE) --all-targets

build: ## Build the library, CLI and examples
	cargo build $(WORKSPACE) --lib --bins --examples

dist: ## Build optimized artifacts with overflow checks
	cargo build $(WORKSPACE) --profile dist --lib --bins --examples

fmt: ## Rewrite Rust and workflow shell formatting
	cargo fmt --package mpblaze-base
	shfmt -i 4 -ci -w scripts/*.sh

fmt-check: ## Check formatting without modifying files
	cargo fmt --package mpblaze-base -- --check
	shfmt -i 4 -ci -d scripts/*.sh
	git diff --check HEAD --

clippy: ## Deny warnings, all and pedantic Clippy lints and panic shortcuts
	cargo clippy $(WORKSPACE) --all-targets -- -D warnings -D clippy::all \
		-D clippy::pedantic -D clippy::dbg_macro -D clippy::todo \
		-D clippy::unimplemented -D clippy::unwrap_used -D clippy::expect_used

scripts: ## Lint the workflow and check repository rules
	shellcheck -s bash scripts/*.sh
	perl -c scripts/links.pl
	cmp AGENTS.md CLAUDE.md
	cmp AGENTS.md GEMINI.md

links: ## Validate local Markdown links and heading anchors
	perl scripts/links.pl

lint: fmt-check clippy scripts links ## All formatting and static checks

test-unit: ## Unit tests, optionally FILTER=substring
	cargo test $(WORKSPACE) --lib -- "$$FILTER"

test-integration: ## API, storage, CLI and I/O integration tests
	cargo test $(WORKSPACE) --test api --test bridge --test durable --test cli --test process --test coordinated --test io_path --test published -- "$$FILTER"

test-doc: ## Rust documentation tests
	cargo test $(WORKSPACE) --doc

test: test-doc ## Standard tests for every target plus doctests
	cargo test $(WORKSPACE) --all-targets

nextest: ## Run all targets with the independent test runner
	cargo nextest run $(WORKSPACE) --all-targets --no-tests fail

test-dist: ## Test optimized code
	cargo test $(WORKSPACE) --profile dist --all-targets

coverage: ## Enforce 95 percent overall and per-file line coverage
	cargo llvm-cov $(WORKSPACE) --fail-under-lines 95 --fail-under-file-lines 95 \
		--fail-under-functions 95 --fail-under-regions 95 \
		--ignore-filename-regex '(/tests/|[/.]tests\.rs|/examples/)'

msrv: ## Check every target on the minimum Rust version
	cargo +1.100.0 check $(WORKSPACE) --all-targets

docs: ## Build public and private Rust documentation with warnings denied
	cargo doc $(WORKSPACE) --no-deps --document-private-items

deny: ## Check advisory, license, source and ban policies
	cargo deny $(LOCKED) check

audit: ## Audit the lockfile with the existing local RustSec database
	cargo audit --no-fetch --no-yanked --deny warnings --file Cargo.lock

example: ## Write the example partition to a new FILE
	cargo run $(LOCKED) --example durable -- "$$FILE"

example-table: ## Create a daily table in a new ROOT across UTC midnight
	cargo run $(LOCKED) --example daily -- create "$$ROOT"

route: ## Resolve NS (signed Unix nanoseconds) in ROOT without writing
	cargo run $(LOCKED) --bin mpblaze -- route "$$ROOT" "$$NS"

inspect: ## Read metadata from FILE
	cargo run $(LOCKED) --bin mpblaze -- inspect "$$FILE"

check-file: ## Verify the complete committed prefix of FILE
	cargo run $(LOCKED) --bin mpblaze -- check "$$FILE"

smoke: ## Exercise the guides, CLI, debug and dist against golden bytes
	bash scripts/smoke.sh

test-workflow: ## Exercise release safeguards without network access
	bash scripts/test-workflow.sh

check: dev lint test docs deny audit test-workflow ## Full local gate before commit

ci: check msrv nextest coverage dist test-dist smoke ## Full offline verification

.PHONY: bench-compare
export ROWS ?= 8192
export SAMPLES ?= 101
bench-compare: python-runtime ## Compare the published core, this checkout and SQLite
	bash scripts/compare.sh

bench: ## Measure strict writes, reopen, checks and scans
	cargo run $(LOCKED) --profile dist --example measure

bench-stream: ## Measure first batch and full ordered streaming
	cargo run $(LOCKED) --profile dist --example measure -- stream

bench-catalog: ## Compare the experimental CPU-only hashing approach
	cargo run $(LOCKED) --profile dist --example measure -- catalog

bench-io: ## Run both ignored CPU and storage controls
	cargo test $(WORKSPACE) --profile dist --lib --test io_path -- --ignored --nocapture

example-selective: ## Exercise ordered writes, point lookup and selective reads
	cargo run $(LOCKED) --example selective

bench-selective: ## Measure cold and warm projection and batched lookups
	cargo run $(LOCKED) --profile dist --example selective -- bench

example-shards: ## Create four independent daily shard roots under a new ROOT
	cargo run $(LOCKED) --example shards -- create "$$ROOT"

example-shard-queries: ## Query daily shards and compare OHLCV with the ordered reference
	cargo run $(LOCKED) --example shard_queries -- smoke

.PHONY: bench-scale
bench-scale: ## Validate durable shards and OHLCV at SCALE_ROWS=1000000, 10000000 or 100000000
	cargo run $(LOCKED) --profile dist --example shard_queries -- scale "$$SCALE_ROWS"

bench-shard-queries: ## Measure route pruning, ordered merge and aggregate states
	cargo run $(LOCKED) --profile dist --example shard_queries -- bench

bench-shards: ## Compare strict serial and parallel writes to the same layout
	cargo run $(LOCKED) --profile dist --example shards -- bench

bench-routing: ## Compare direct files with two-day table requests
	cargo run $(LOCKED) --profile dist --example daily -- bench

example-compression: ## Write and check a new grouped FILE
	cargo run $(LOCKED) --example compression -- create "$$FILE"

bench-compression: ## Compare raw and grouped files using identical rows
	cargo run $(LOCKED) --profile dist --example compression -- bench

example-ingestion: ## Write and retry identified submissions in a new FILE
	cargo run $(LOCKED) --example ingestion -- create "$$FILE"

owner-status: ## Inspect the live coordinated owner on SOCKET
	cargo run $(LOCKED) --bin mpblaze -- owner-status "$$SOCKET"

force-sync: ## Ask a running owner to persist through its cutoff on SOCKET
	cargo run $(LOCKED) --bin mpblaze -- force-sync "$$SOCKET"

bench-ingestion: ## Compare strict and buffered publication through a durable barrier
	cargo run $(LOCKED) --profile dist --example ingestion -- bench

example-replacement: ## Write full revisions to a new FILE and reopen the winning row
	cargo run $(LOCKED) --example replacement -- create "$$FILE"

bench-replacement: ## Compare skewed versioned reads with a full scan
	cargo run $(LOCKED) --profile dist --example replacement -- bench

example-mutations: ## Patch a price and delete a key interval in a new FILE
	cargo run $(LOCKED) --example mutations -- create "$$FILE"

bench-mutations: ## Measure point and range reads with equivalent visible rows
	cargo run $(LOCKED) --profile dist --example mutations -- bench

example-compaction: ## Rewrite duplicate rows and verify a pinned snapshot on a fresh FILE
	cargo run $(LOCKED) --example compaction -- create "$$FILE"

bench-compaction: ## Measure foreground p99 during maintenance and rewrite amplification
	cargo run $(LOCKED) --profile dist --example compaction -- bench

schema-diff: ## Compare ROOT with a proposed NEXT filename in that directory
	cargo run $(LOCKED) --bin mpblaze -- schema-diff "$$ROOT" "$$NEXT"

migrate: ## Preview a compatible addition, APPLY=1 to switch generations
rebuild: ## Preview an explicit rebuild, APPLY=1 to switch datasets
migrate rebuild:
	@case "$$APPLY" in 1) set -- ;; ''|0) set -- --dry-run ;; *) echo "Use APPLY=0 or APPLY=1" >&2; exit 2 ;; esac; \
	cargo run $(LOCKED) --bin mpblaze -- $@ "$$ROOT" "$$NEXT" "$$@"

example-coordinated: ## Run two producers and revoke old tickets in a new private ROOT
	cargo run $(LOCKED) --example coordinated -- create "$$ROOT"

bench-coordinated: ## Compare local admission, socket contention and durable handoff
	cargo run $(LOCKED) --profile dist --example coordinated -- bench

example-evolution: ## Add a fee and pin the original snapshot in a new ROOT
	cargo run $(LOCKED) --example evolution -- create "$$ROOT"

bench-evolution: ## Measure schema verification and copy time
	cargo run $(LOCKED) --profile dist --example evolution -- bench

example-materialized: ## Reconcile saved venue aggregates in new FILE and VIEWS
	cargo run $(LOCKED) --example materialized -- create "$$FILE" "$$VIEWS"

bench-materialized: ## Compare exact and reconciled aggregates with a source scan
	cargo run $(LOCKED) --profile dist --example materialized -- bench

example-codegen: ## Generate, compile and run selected views in new FILE and VIEWS
	bash scripts/compiled.sh create

bench-codegen: ## Compare dynamic and generated consumers
	bash scripts/compiled.sh bench

codegen: ## Emit selected Rust modules to stdout for space-separated NAMES
	@[[ "$$NAMES" != *$$'\n'* ]] || { echo 'NAMES must be a single line' >&2; exit 2; }
	@read -ra names <<< "$$NAMES" && cargo run $(LOCKED) --bin mpblaze -- codegen "$$FILE" "$$VIEWS" "$${names[@]}"

example-aggregates: ## Check grouped means across a correction and deletion in new FILE and VIEWS
	cargo run $(LOCKED) --example aggregates -- create "$$FILE" "$$VIEWS"

bench-aggregates: ## Compare scalar and parallel aggregation on the same snapshot
	cargo run $(LOCKED) --profile dist --example aggregates -- bench

example-views: ## Bind and reload a decimal price filter in new FILE and VIEWS
	cargo run $(LOCKED) --example views -- create "$$FILE" "$$VIEWS"

explain-view: ## Validate VIEWS against FILE and explain NAME without a scan
	cargo run $(LOCKED) --bin mpblaze -- explain-view "$$FILE" "$$VIEWS" "$$NAME"

bench-views: ## Measure parsing, binding and execution on a pinned snapshot
	cargo run $(LOCKED) --profile dist --example views -- bench

example-parallel: ## Filter dictionary venues and nullable prices in a new FILE
	cargo run $(LOCKED) --example parallel -- create "$$FILE"

bench-parallel: ## Measure ordered parallel scans, cancellation and price kernels
	cargo run $(LOCKED) --profile dist --example parallel -- bench

example-paths: ## Rank trades by price and patch the winner in a new FILE
	cargo run $(LOCKED) --example paths -- create "$$FILE"

bench-paths: ## Compare cold and warm Top-N, filter cache and full sort
	cargo run $(LOCKED) --profile dist --example paths -- bench

example-sealing: ## Seal and verify a new FILE, preserving duplicates
	cargo run $(LOCKED) --example sealing -- create "$$FILE"

bench-sealing: ## Measure scanning before and after archive finalization
	cargo run $(LOCKED) --profile dist --example sealing -- bench

verify-file: ## Check the logical digest and structure of a sealed FILE
	cargo run $(LOCKED) --bin mpblaze -- verify "$$FILE"

analyze: ## Report address space and reusable capacity for FILE
	cargo run $(LOCKED) --bin mpblaze -- analyze "$$FILE"

compact: ## Preview compaction of FILE, set APPLY=1 to publish
optimize: ## Preview a rewrite of FILE, set APPLY=1 to publish
defragment: ## Preview relocation to the lower bank of FILE, set APPLY=1 to publish
seal: ## Preview finalization of FILE, set APPLY=1 to close admission permanently
compact optimize defragment seal:
	@case "$$APPLY" in 1) set -- ;; ''|0) set -- --dry-run ;; *) echo "Use APPLY=0 or APPLY=1" >&2; exit 2 ;; esac; \
	cargo run $(LOCKED) --bin mpblaze -- $@ "$$FILE" "$$@"

bench-all: bench bench-stream bench-catalog bench-routing bench-shards bench-shard-queries bench-selective bench-compression bench-ingestion bench-replacement bench-mutations bench-compaction bench-sealing bench-paths bench-parallel bench-views bench-aggregates bench-codegen bench-materialized bench-evolution bench-coordinated bench-io ## Run measurements serially

mutants: ## Run mutations in place on a clean checkout, optionally FILTER=regex MUTANT_FILE=glob
	@bash scripts/release.sh clean && \
	cargo mutants --in-place --no-shuffle --test-tool cargo --output target \
		--cargo-arg=--frozen --cargo-arg=--locked --cargo-arg=--offline \
		$${MUTANT_FILE:+--file "$$MUTANT_FILE"} --re "$${FILTER:-.}"

package: ## Build and test a local archive, including uncommitted inputs
	bash scripts/release.sh package

.PHONY: client-check client-core python-runtime lint-python test-python coverage-python example-python bench-python package-python

export UV_OFFLINE := 1
export UV_PYTHON_DOWNLOADS := never
export PYTHONDONTWRITEBYTECODE := 1
export MPB_BIN = $(CURDIR)/target/dist/mpblaze
export MPB_FIXTURE = $(CURDIR)/target/dist/examples/conformance
export MPB_PY_ZIP = $(CURDIR)/target/mpblaze-1.1.0.zip
PYRUN = uv run --no-sync python -B -P -W error
PYCLIENT = PYTHONPATH="$(CURDIR)/clients/python" $(PYRUN) clients/python/

client-core:
	cargo build $(WORKSPACE) --profile dist --bin mpblaze --example conformance --target-dir target

python-runtime:
	@grep -Eq '^home = .*/uv/python/cpython-3\.12\.14-.*/bin$$' .venv/pyvenv.cfg
	@grep -Fxq 'implementation = CPython' .venv/pyvenv.cfg
	@grep -q '^uv = ' .venv/pyvenv.cfg
	$(PYCLIENT)checks.py lint

lint-python: python-runtime ## Check the interpreter and compile Python sources with fatal warnings

coverage-python: python-runtime client-core ## Run Python tests and enforce 95% executable lines per module
	$(PYCLIENT)checks.py coverage

test-python: coverage-python ## Exercise both directions with the native Rust reference
	$(PYCLIENT)conformance.py

example-python: python-runtime client-core ## Create and reopen a temporary Trade file
	$(PYCLIENT)example.py

bench-python: python-runtime client-core ## Compare native scan, pipe round trips, conversions and end-to-end reads
	$(PYCLIENT)bench.py

package-python: python-runtime client-core ## Create and verify an importable source zip without installers
	$(PYCLIENT)checks.py package
	PYTHONPATH="$$MPB_PY_ZIP" $(PYRUN) -c 'import mpblaze, os; assert mpblaze.__file__.startswith(os.environ["MPB_PY_ZIP"] + "/")'
	PYTHONPATH="$$MPB_PY_ZIP" $(PYRUN) clients/python/example.py
	PYTHONPATH="$$MPB_PY_ZIP" $(PYRUN) clients/python/conformance.py

.PHONY: previous-clients node-runtime lint-node test-node coverage-node example-node bench-node package-node conformance

export NODE ?= node

node-runtime:
	@test "$$("$$NODE" --version)" = v24.21.0 || { echo "Set NODE to an existing Node.js 24.21.0 executable" >&2; exit 1; }

lint-node: node-runtime ## Parse the ESM client, examples and test suites without installing packages
	@set -e; for file in clients/nodejs/src/*.mjs clients/nodejs/src/*.d.mts clients/nodejs/*.mjs; do "$$NODE" --check "$$file"; done

coverage-node: lint-node client-core ## Check client line, function and branch coverage with the Node test runner
	"$$NODE" --expose-gc --experimental-test-coverage --test-coverage-lines=95 \
	  --test-coverage-functions=95 --test-coverage-branches=95 \
	  --test-reporter=spec --test-reporter-destination=stdout \
	  --test-reporter=lcov --test-reporter-destination=target/node.lcov \
	  --test-coverage-include='clients/nodejs/src/*.mjs' --test \
	  clients/nodejs/codec.test.mjs clients/nodejs/transport.test.mjs clients/nodejs/index.test.mjs
	@awk -F: 'NR!=FNR { next } /^SF:/ { file=$$2; hit=total=0 } /^LH:/ { hit=$$2 } /^LF:/ { total=$$2 } \
	  /^end_of_record/ { if (!total || 100*hit < 95*total) { print file, "below 95% lines"; exit 1 } seen[file]=1 } \
	  END { for (i=2; i<ARGC; i++) if (!seen[ARGV[i]]) { print "Missing coverage for", ARGV[i]; exit 1 } }' \
	  target/node.lcov clients/nodejs/src/*.mjs

test-node: coverage-node ## Exercise the asynchronous adapter and real worker

example-node: node-runtime client-core ## Insert, conditionally patch and reopen a sample file
	"$$NODE" clients/nodejs/example.mjs

bench-node: node-runtime client-core ## Measure conversions, retained buffers and event-loop delay
	"$$NODE" --expose-gc clients/nodejs/bench.mjs

package-node: node-runtime client-core ## Build and exercise the standalone Node source archive
	bash scripts/package-node.sh

previous-clients: python-runtime node-runtime client-core ## Verify trusted prior adapters with this worker
	@test -f "$$OLD_NODE/src/index.mjs" && test -f "$$OLD_PYTHON" || { echo "Set OLD_NODE to an extracted package and OLD_PYTHON to a source zip"; exit 1; }
	PYTHONPATH="$$OLD_PYTHON" $(PYRUN) clients/conformance/previous.py
	"$$NODE" clients/conformance/previous.mjs

conformance: python-runtime node-runtime client-core ## Cross-read and patch real files using all three clients
	PYTHONPATH="$(CURDIR)/clients/python" "$$NODE" clients/nodejs/conformance.mjs

client-check: test-python example-python bench-python package-python test-node example-node bench-node package-node conformance ## Check all optional client packages

release-check: ci bench-all package client-check ## Complete offline release rehearsal

publish-dry-run: release-check ## Rehearse the upload online without publishing
	bash scripts/release.sh dry-run

publish: ## Publish the exact VERSION from clean, pushed main after every gate
	@bash scripts/release.sh publish

verify-publish: ## Check crates.io metadata and archive checksum for VERSION
	bash scripts/release.sh verify

bump: ## Prepare one higher VERSION for a release batch on clean dev
	@bash scripts/release.sh bump
