#!/usr/bin/env bash
# Build a real consumer against the generated modules without another Cargo graph.
set -euo pipefail

flags=(--locked --offline --frozen)
target=$(cargo metadata "${flags[@]}" --no-deps --format-version 1 | jq -er .target_directory)
mkdir -p "$target"
scratch=$(mktemp -d "$target/codegen.XXXXXXXX")
trap 'rm -f -- "$scratch"/{build.json,build-script,selected.rs,cli.rs,consumer,quotes.mpart,views.toml,changed.toml} "$scratch"/{consumer,build-script}.*.rcgu.o; rmdir "$scratch"' EXIT
mode=${1:-smoke}
opt=(-C opt-level=3)
case "$mode" in
    bench)
        flags+=(--profile dist)
        opt+=(-C lto=thin)
        ;;
    smoke | create) ;;
    *) exit 2 ;;
esac
cargo build "${flags[@]}" --example codegen --bin mpblaze --lib --message-format json >"$scratch/build.json"
binary() {
    jq -er --arg name "$1" 'select(.target.name == $name) | .executable | select(type == "string")' "$scratch/build.json"
}
library=$(jq -er 'select(.target.name == "mpblaze_base") | .filenames[] |
    select(endswith(".rlib"))' "$scratch/build.json")
deps=()
while IFS= read -r dir; do
    deps+=("-Ldependency=$dir")
done < <(jq -r '.filenames[]? | select(endswith(".rlib") or endswith(".dylib") or endswith(".so")) |
    split("/") | .[:-1] | join("/")' "$scratch/build.json" | sort -u)
compile() {
    rustc --edition 2024 -D warnings "${opt[@]}" "${deps[@]}" --extern "mpblaze_base=$library" "$@"
}
if [[ $mode == create ]]; then
    file=${FILE:?}
    views=${VIEWS:?}
else
    file="$scratch/quotes.mpart"
    views="$scratch/views.toml"
fi
"$(binary codegen)" "$file" "$views"
cli=$(binary mpblaze)
"$cli" codegen "$file" "$views" totals above_price >"$scratch/selected.rs"
"$cli" codegen "$file" "$views" above_price totals >"$scratch/cli.rs"
cmp "$scratch/selected.rs" "$scratch/cli.rs"
if [[ $mode == smoke ]]; then
    compile clients/rust/examples/compiled/build.rs -o "$scratch/build-script"
    (
        cd "$scratch"
        OUT_DIR="$PWD" ./build-script
        cmp selected.rs cli.rs
        sed 's/price > :minimum/price < :minimum/' views.toml >changed.toml
        mv changed.toml views.toml
        OUT_DIR="$PWD" ./build-script
        if cmp -s selected.rs cli.rs; then
            exit 1
        fi
        sed 's/price < :minimum/price > :minimum/' views.toml >changed.toml
        mv changed.toml views.toml
        OUT_DIR="$PWD" ./build-script
        cmp selected.rs cli.rs
    )
fi
export OUT_DIR="$scratch"
time compile clients/rust/examples/compiled/execute.rs -o "$scratch/consumer"
"$scratch/consumer" "$file" "$views" "$mode"
