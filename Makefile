CARGO_FLAGS := --workspace --locked --offline --frozen

.PHONY: check
check:
	cargo fmt --check --package mpblaze-base
	cargo check $(CARGO_FLAGS) --all-targets
	cargo clippy $(CARGO_FLAGS) --all-targets -- -D warnings
	cargo test $(CARGO_FLAGS)
	RUSTDOCFLAGS="-D warnings" cargo doc $(CARGO_FLAGS) --no-deps
	cargo deny --locked --offline --frozen check
	cmp AGENTS.md CLAUDE.md
	cmp AGENTS.md GEMINI.md

.PHONY: coverage
coverage:
	cargo llvm-cov $(CARGO_FLAGS) --fail-under-lines 95 --fail-under-file-lines 95 \
		--fail-under-functions 95 --fail-under-regions 95 \
		--ignore-filename-regex '(/tests/|/tests\.rs|/examples/)'
