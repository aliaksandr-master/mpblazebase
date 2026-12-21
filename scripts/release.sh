#!/usr/bin/env bash
# The only real upload is in publish(). All other modes are local or read-only.
set -euo pipefail

fail() {
    echo "$*" >&2
    exit 1
}

clean() {
    local state
    state=$(git status --porcelain --untracked-files=all)
    [[ -z $state ]] || fail "Commit or resolve local changes first."
}

stable() {
    local number='(0|[1-9][0-9]*)'
    [[ $1 =~ ^$number\.$number\.$number$ ]] || fail "Expected VERSION=X.Y.Z without a prefix or leading zeros."
}

exact_version() {
    stable "${VERSION:-}"
    [[ $VERSION == "$version" ]] || fail "VERSION must match mpblaze-base $version."
}

check_local() {
    clean
    [[ $(git symbolic-ref --short HEAD) == main ]] || fail "Publish only from main."
    [[ $(git rev-parse HEAD) == "$1" ]] || fail "HEAD changed during verification."
}

check_source() {
    local remote
    check_local "$1"
    remote=$(git ls-remote --exit-code origin refs/heads/main)
    [[ ${remote%%[[:space:]]*} == "$1" ]] || fail "Push the verified commit to origin/main first."
    check_local "$1"
}

checksum() {
    shasum -a 256 "$archive" | awk 'NR == 1 {print $1}'
}

# Cargo packages the core without the workspace-only re-export. Remove
# exactly that stanza from the reference, never from the archive under test.
registry_lock() {
    perl -0777 -e '
        my $lock = <STDIN> // "";
        my $local = qq{[[package]]\nname = "mpblaze-base-vector"\nversion = "0.1.0"\n}
                  . qq{dependencies = [\n "mpblaze-base",\n]\n\n};
        ($lock =~ s/^\Q$local\E(?=\[\[package\]\]\n)//mg) == 1
            or die "Unexpected workspace lockfile layout.\n";
        print $lock;
    '
}

check_lock() {
    local file=${archive%.crate}/Cargo.lock
    registry_lock | cmp -s - "$file" || fail "Packaged lockfile differs from the dependency graph."
    tar -xOzf "$archive" "mpblaze-base-$version/Cargo.lock" | cmp -s - "$file" ||
        fail "Archive lockfile differs from the tested lockfile."
}

# Cargo's include patterns can pick up ignored files even on a clean checkout.
check_archive() {
    local head=$1 dir=${archive%.crate} path
    git cat-file blob "$head:Cargo.lock" | check_lock
    tar -tzf "$archive" | while IFS= read -r path; do
        [[ $path == "mpblaze-base-$version/"* ]] || fail "Unexpected archive root."
        path=${path#*/}
        case "/$path" in
            */../* | */.env* | */dotenv* | *.pem) fail "Unexpected archive path." ;;
            /Cargo.toml) continue ;; # Cargo generates this from Cargo.toml.orig.
            /Cargo.lock) continue ;; # Already compared with the committed graph and tar member.
            /.cargo_vcs_info.json)
                jq -e --arg head "$head" '.git.sha1 == $head and (.git.dirty != true)' "$dir/$path" >/dev/null
                continue
                ;;
        esac
        git cat-file blob "$head:${path%.orig}" | cmp - "$dir/$path" ||
            fail "Untracked or changed archive member: $path"
    done
}

# Cargo can reuse a packaged library for later workspace tests at the same
# version. Cargo treats a nested target/package as a standalone workspace.
archive_cargo() {
    local target=${archive%/package/*}
    CARGO_TARGET_DIR="$target" CARGO_BUILD_BUILD_DIR="$target" cargo "$@"
}

check_license() {
    jq -e '[.packages[] | select(.name == "mpblaze-base") | .license] == ["Apache-2.0"]' <<<"$1" >/dev/null ||
        fail "Expected Apache-2.0 for mpblaze-base."
    [[ -s LICENSE && -s NOTICE ]] || fail "Expected nonempty LICENSE and NOTICE."
}

package() {
    archive_cargo package --locked --offline --frozen --allow-dirty
    local dir=${archive%.crate}
    local file
    check_lock <Cargo.lock
    for file in Cargo.toml.orig LICENSE NOTICE README.md docs/getting-started.md docs/user-guide.md \
        docs/multi-model.md clients/rust/examples/multimodel.rs clients/rust/examples/compiled/link.rs \
        clients/rust/examples/measure_models.rs clients/rust/examples/ttl.rs clients/rust/examples/ttl.toml \
        docs/development.md docs/performance-plan.md \
        clients/conformance/previous.mjs clients/conformance/previous.py \
        clients/rust/examples/shards.rs clients/rust/examples/shard_queries.rs \
        clients/conformance/raw-v1.golden clients/conformance/raw-v2.golden \
        clients/rust/examples/durable.rs clients/rust/examples/trades.rs clients/rust/examples/daily.rs \
        clients/rust/examples/selective.rs clients/rust/examples/compression.rs \
        clients/rust/examples/ingestion.rs clients/rust/examples/replacement.rs \
        clients/rust/examples/mutations.rs clients/rust/examples/compaction.rs \
        clients/rust/examples/sealing.rs \
        clients/rust/examples/paths.rs \
        clients/rust/examples/parallel.rs \
        clients/rust/examples/views.rs \
        clients/rust/examples/aggregates.rs \
        clients/rust/examples/codegen.rs \
        clients/rust/examples/compiled/build.rs \
        clients/rust/examples/compiled/execute.rs \
        clients/rust/examples/compiled/fixture.rs \
        clients/rust/examples/materialized.rs \
        clients/rust/examples/evolution.rs \
        clients/rust/examples/coordinated.rs clients/rust/examples/conformance.rs \
        clients/python/mpblaze/__init__.py clients/python/mpblaze/_wire.py \
        clients/python/README.md clients/python/pyproject.toml clients/python/example.py \
        clients/python/conformance.py clients/python/bench.py clients/python/checks.py \
        clients/python/test_client.py \
        clients/nodejs/README.md \
        clients/nodejs/src/codec.mjs \
        clients/nodejs/src/transport.mjs \
        clients/nodejs/src/index.mjs \
        clients/nodejs/src/index.d.mts \
        clients/nodejs/package.json \
        clients/nodejs/example.mjs \
        clients/nodejs/bench.mjs \
        clients/nodejs/conformance.mjs \
        clients/nodejs/index.test.mjs \
        clients/nodejs/transport.test.mjs \
        clients/nodejs/codec.test.mjs; do
        cmp "${file%.orig}" "$dir/$file"
    done
    archive_cargo test --manifest-path "$dir/Cargo.toml" --locked --offline --frozen --all-targets
    archive_cargo test --manifest-path "$dir/Cargo.toml" --locked --offline --frozen --doc
    printf 'Archive %s\n' "$archive"
    checksum
}

registry() {
    curl --silent --show-error --fail --max-time 30 --retry 2 \
        --user-agent 'mpblaze-base-release (https://github.com/aliaksandr-master/mpblazebase)' \
        "https://crates.io/api/v1/crates/mpblaze-base/$version"
}

verify() {
    local expected=$1
    registry | jq -er --arg version "$version" --arg sha "$expected" '
        .version | select(.crate == "mpblaze-base" and .num == $version and
        .license == "Apache-2.0" and .yanked == false and .checksum == $sha) |
        "Verified \(.crate) \(.num) on crates.io (\(.license)), SHA-256 \(.checksum)"' ||
        fail "Registry verification failed. Check crates.io before attempting another upload."
}

check_inventory() {
    local tested current
    tested=$(tar -tzf "$archive" | cut -d/ -f2- | LC_ALL=C sort)
    current=$(archive_cargo package --list --locked --offline --frozen | LC_ALL=C sort)
    [[ -n $tested && $current == "$tested" ]] || fail "Package contents changed before upload."
}

publish() {
    exact_version
    local head=$1 sha
    check_source "$head"
    # Never inherit ignore-errors, keep-going, assume-old or dry-run settings.
    unset MAKEFLAGS MFLAGS GNUMAKEFLAGS MAKEOVERRIDES
    make release-check
    check_source "$head"
    sha=$(checksum)
    check_archive "$head"
    CARGO_NET_OFFLINE=false archive_cargo publish --locked --registry crates-io -p "mpblaze-base@$version" --dry-run
    [[ $(checksum) == "$sha" ]] || fail "The dry-run archive differs from the tested archive."
    check_source "$head"
    check_inventory
    printf 'Publishing mpblaze-base %s from %s (SHA-256 %s)\n' "$version" "$head" "$sha"
    CARGO_NET_OFFLINE=false archive_cargo publish --locked --registry crates-io -p "mpblaze-base@$version"
    verify "$sha"
}

# Stable single-package releases only. Cargo owns lockfile serialization.
bump() {
    stable "${VERSION:-}"
    stable "$version"
    clean
    [[ $(git symbolic-ref --quiet --short HEAD) == dev ]] || fail "Prepare release versions only on dev."
    jq -en --arg old "$version" --arg new "$VERSION" \
        'def parts: split(".") | map(tonumber); ($new|parts) > ($old|parts)' >/dev/null ||
        fail "VERSION must be higher than $version."
    local manifest file
    manifest=$(OLD_VERSION=$version VERSION=$VERSION perl -0777 -pe '
        s/^(\[package\]\nname = "mpblaze-base"\nversion = ")\Q$ENV{OLD_VERSION}\E"$/$1$ENV{VERSION}"/m
            or die "Unexpected package layout in Cargo.toml\n";
    ' Cargo.toml)
    printf '%s\n' "$manifest" >Cargo.toml
    cargo update --offline -p mpblaze-base
    # Reject any resolution change beyond this package's version.
    for file in Cargo.toml Cargo.lock; do
        git show "HEAD:$file" | perl -pe '
            if (/^name = "mpblaze-base"$/) { $next = 1 }
            elsif ($next) { s/^version = ".*"$/version = "$ENV{VERSION}"/; $next = 0 }
        ' | cmp - "$file" || fail "Unexpected change to $file. Review the diff before continuing."
    done
    cargo metadata --format-version 1 --locked --offline --frozen >/dev/null
    git diff -- Cargo.toml Cargo.lock
}

main() {
    local metadata version archive head
    if [[ $1 == publish ]]; then head=$(git rev-parse HEAD); fi
    metadata=$(cargo metadata --format-version 1 --no-deps --locked --offline --frozen)
    case $1 in
        package | dry-run | publish | verify) check_license "$metadata" ;;
    esac
    version=$(jq -er '.packages[] | select(.name == "mpblaze-base") | .version' <<<"$metadata")
    archive="$(jq -er '.target_directory' <<<"$metadata")/registry/target/package/mpblaze-base-$version.crate"
    case $1 in
        version) echo "$version" ;;
        clean) clean ;;
        bump) bump ;;
        package) package ;;
        dry-run) CARGO_NET_OFFLINE=false archive_cargo publish --locked --registry crates-io -p "mpblaze-base@$version" --allow-dirty --dry-run ;;
        publish) publish "$head" ;;
        verify)
            exact_version
            local sha
            sha=$(checksum)
            verify "$sha"
            ;;
        *) fail "Unknown release operation." ;;
    esac
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    main "$@"
fi
