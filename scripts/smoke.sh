#!/usr/bin/env bash
# Compile the actual Markdown snippets, then cross-read both build profiles.
set -euo pipefail

root=$PWD
flags=(--locked --offline --frozen)
target=$(cargo metadata "${flags[@]}" --no-deps --format-version 1 | jq -er .target_directory)
mkdir -p "$target"
scratch=$(mktemp -d "$target/guide.XXXXXXXX")
cleanup() {
    local slot dir child
    if [[ -d "$scratch/shards" ]]; then
        for slot in 0 1 2 3; do
            dir="$scratch/shards/$slot"
            rm -f -- "$dir/mpblaze.toml" "$dir/1970/01/01.mpart"
            for child in "$dir/1970/01" "$dir/1970" "$dir"; do
                if [[ -d "$child" ]]; then rmdir "$child"; fi
            done
        done
        rmdir "$scratch/shards"
    fi
    rm -f -- "$scratch"/{first,guide,build.json,dist.json,first-trades.mpart,ordered.mpart,debug.mpart,dist.mpart,grouped.mpart,grouped-guide.mpart,queued.mpart,revisions.mpart,mutations.mpart,compact.mpart,sealed.mpart,paths.mpart,parallel.mpart,views.mpart,views.toml,agg.mpart,agg.toml,saved.mpart,saved.toml,append.mpart,mutable.mpart}
    rmdir "$scratch"
}
trap cleanup EXIT

cargo build "${flags[@]}" --lib --bin mpblaze --example durable --message-format json >"$scratch/build.json"
cargo build "${flags[@]}" --profile dist --bin mpblaze --example durable --message-format json >"$scratch/dist.json"
executable() {
    jq -er --arg name "$2" 'select(.reason == "compiler-artifact" and .target.name == $name) |
        .executable | select(type == "string")' "$scratch/$1.json"
}
library=$(jq -er 'select(.target.name == "mpblaze_base") | .filenames[] |
    select(endswith(".rlib"))' "$scratch/build.json")
# Cargo can put each dependency in its own output directory.
dirs=()
while IFS= read -r dir; do
    dirs+=("-Ldependency=$dir")
done < <(jq -r '.filenames[]? | select(endswith(".rlib") or endswith(".dylib") or endswith(".so")) |
    split("/") | .[:-1] | join("/")' "$scratch/build.json" | sort -u)

blocks() {
    awk '/^```rust$/ {code=1; next} /^```$/ {code=0} code' "$1"
}

compile() {
    rustc --edition 2024 -D warnings "${dirs[@]}" \
        --extern "mpblaze_base=$library" -o "$scratch/$1" -
}

blocks docs/getting-started.md | compile first
{
    blocks docs/user-guide.md
    cat clients/rust/examples/trades.rs
    cat <<'RUST'
fn main() -> mpblaze_base::Result<()> {
    use mpblaze_base::{accelerators::FileFactory, engine::Local};
    use std::path::Path;
    let path = Path::new("ordered.mpart");
    assert!(supports_durable_writes("ordered.mpart")?);
    let writer = Local.create_file(path, &options())?;
    assert_eq!(append_prices(&writer)?, 1);
    assert_eq!(append_fragments(&writer)?, 2);
    assert_eq!(selected_prices(&writer)?, [110, 111].map(|p| vec![Cell::I64(p)]));
    assert_eq!(count_rows(&writer)?, 5);
    assert_eq!(managed_count(&writer)?, 5);
    assert_eq!(labels().field, 3);
    let grouped = Local.create_file(Path::new("grouped-guide.mpart"), &grouped_trades()?)?;
    assert_eq!(append_prices(&grouped)?, 1);
    assert_eq!(count_rows(&grouped)?, 2);
    drop(writer);
    assert!(check_file(path)?);
    let reader = Local.open_file(Path::new("first-trades.mpart"), &options())?;
    assert_eq!(count_rows(&reader)?, 2);
    Ok(())
}
RUST
} | compile guide

cargo run "${flags[@]}" --example ingestion -- create "$scratch/queued.mpart"
cargo run "${flags[@]}" --example replacement -- create "$scratch/revisions.mpart"
cargo run "${flags[@]}" --example mutations -- create "$scratch/mutations.mpart"
cargo run "${flags[@]}" --example compaction -- create "$scratch/compact.mpart"
cargo run "${flags[@]}" --example paths -- create "$scratch/paths.mpart"
cargo run "${flags[@]}" --bin mpblaze -- check "$scratch/paths.mpart"
cargo run "${flags[@]}" --example parallel -- create "$scratch/parallel.mpart"
cargo run "${flags[@]}" --bin mpblaze -- check "$scratch/parallel.mpart"
cargo run "${flags[@]}" --example aggregates -- create "$scratch/agg.mpart" "$scratch/agg.toml"
cargo run "${flags[@]}" --bin mpblaze -- explain-view "$scratch/agg.mpart" "$scratch/agg.toml" totals
cargo run "${flags[@]}" --bin mpblaze -- check "$scratch/agg.mpart"
bash scripts/compiled.sh smoke
cargo run "${flags[@]}" --example materialized -- create "$scratch/saved.mpart" "$scratch/saved.toml"
cargo run "${flags[@]}" --bin mpblaze -- check "$scratch/saved.mpart"
cargo run "${flags[@]}" --example evolution -- smoke
cargo run "${flags[@]}" --example coordinated -- smoke
for profile in append mutable; do
    for op in create verify; do
        cargo run "${flags[@]}" --example conformance -- "$op" "$profile" "$scratch/$profile.mpart"
    done
done
cargo run "${flags[@]}" --example views -- create "$scratch/views.mpart" "$scratch/views.toml"
cargo run "${flags[@]}" --bin mpblaze -- explain-view "$scratch/views.mpart" "$scratch/views.toml" above_price
cargo run "${flags[@]}" --bin mpblaze -- check "$scratch/views.mpart"
cargo run "${flags[@]}" --example sealing -- create "$scratch/sealed.mpart"
cargo run "${flags[@]}" --bin mpblaze -- verify "$scratch/sealed.mpart"
cargo run "${flags[@]}" --bin mpblaze -- analyze "$scratch/compact.mpart"
cargo run "${flags[@]}" --bin mpblaze -- compact "$scratch/compact.mpart" --dry-run
cargo run "${flags[@]}" --bin mpblaze -- defragment "$scratch/compact.mpart"
cargo run "${flags[@]}" --bin mpblaze -- check "$scratch/compact.mpart"
cargo run "${flags[@]}" --example selective
cargo run "${flags[@]}" --example compression -- create "$scratch/grouped.mpart"
cargo run "${flags[@]}" --example daily -- smoke
cargo run "${flags[@]}" --example shard_queries -- smoke
cargo run "${flags[@]}" --example shards -- create "$scratch/shards"
for shard in "$scratch"/shards/*/1970/01/01.mpart; do
    cargo run "${flags[@]}" --bin mpblaze -- check "$shard"
done

cd "$scratch"
./first
./guide
"$(executable build durable)" debug.mpart
"$(executable dist durable)" dist.mpart
cmp debug.mpart "$root/clients/conformance/raw-v2.golden"
cmp dist.mpart "$root/clients/conformance/raw-v2.golden"
debug_cli=$(executable build mpblaze)
"$debug_cli" inspect dist.mpart
"$debug_cli" check dist.mpart
"$(executable dist mpblaze)" check debug.mpart
