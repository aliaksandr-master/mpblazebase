#!/usr/bin/env bash
# Each case runs in a new shell so errexit behaves exactly as in the recipe.
set -euo pipefail

if [[ $# == 0 ]]; then
    for scenario in missing mismatch dirty branch remote gate changed archive dry fail success \
        bump bump-main bump-detached downgrade unstable drift early late untracked ignored wrong-sha wrong-license wrong-manifest missing-notice yanked package lock \
        lock-ok lock-package lock-publish lock-tar; do
        result=0
        log=$(bash "$0" "$scenario" 2>&1) || result=$?
        log=${log//$'Publishing mpblaze-base 1.2.3 from original (SHA-256 original)\n'/}
        case $scenario in
            success) [[ $result == 0 && $log == $'gate\ndry-run\nupload\nVerified mpblaze-base 1.2.3 on crates.io (Apache-2.0), SHA-256 original' ]] ;;
            wrong-sha | wrong-license | yanked) [[ $result != 0 && $log == $'gate\ndry-run\nupload\nRegistry verification failed.'* ]] ;;
            missing-notice) [[ $result != 0 && $log == 'Expected nonempty LICENSE and NOTICE.' ]] ;;
            wrong-manifest) [[ $result != 0 && $log == 'Expected Apache-2.0 for mpblaze-base.' ]] ;;
            fail) [[ $result != 0 && $log == $'gate\ndry-run\nupload' ]] ;;
            missing) [[ $result != 0 && $log == 'Expected VERSION='* ]] ;;
            mismatch) [[ $result != 0 && $log == 'VERSION must match'* ]] ;;
            dirty) [[ $result != 0 && $log == 'Commit or resolve'* ]] ;;
            branch) [[ $result != 0 && $log == 'Publish only from main.' ]] ;;
            remote) [[ $result != 0 && $log == 'Push the verified'* ]] ;;
            gate) [[ $result != 0 && $log == 'gate' ]] ;;
            early) [[ $result != 0 && $log == "HEAD changed during verification." ]] ;;
            changed) [[ $result != 0 && $log == $'gate\nHEAD changed during verification.' ]] ;;
            late) [[ $result != 0 && $log == $'gate\ndry-run\nHEAD changed during verification.' ]] ;;
            untracked) [[ $result != 0 && $log == 'gate' ]] ;;
            ignored) [[ $result != 0 && $log == $'gate\ndry-run\nPackage contents changed before upload.' ]] ;;
            archive) [[ $result != 0 && $log == $'gate\ndry-run\nThe dry-run archive differs from the tested archive.' ]] ;;
            dry) [[ $result != 0 && $log == $'gate\ndry-run' ]] ;;
            bump) [[ $result == 0 && $log == 'version checked' ]] ;;
            bump-main | bump-detached) [[ $result != 0 && $log == 'Prepare release versions only on dev.' ]] ;;
            package) [[ $result == 0 && $log == $'package\n--all-targets\n--doc\nArchive /example/registry/target/package/mpblaze-base-1.2.3.crate\noriginal' ]] ;;
            lock) [[ $result == 0 && -z $log ]] ;;
            lock-ok) [[ $result == 0 && $log == 'lock verified' ]] ;;
            lock-package | lock-publish) [[ $result != 0 && $log == 'Packaged lockfile differs from the dependency graph.' ]] ;;
            lock-tar) [[ $result != 0 && $log == 'Archive lockfile differs from the tested lockfile.' ]] ;;
            downgrade) [[ $result != 0 && $log == *'must be higher'* ]] ;;
            unstable) [[ $result != 0 && $log == *'Expected VERSION'* ]] ;;
            drift) [[ $result != 0 && $log == *'Unexpected change to Cargo.lock'* ]] ;;
            *) exit 2 ;;
        esac || {
            echo "Unexpected release behavior for $scenario ($result): $log" >&2
            exit 1
        }
    done
    echo "Release guard checks passed."
    exit 0
fi

# shellcheck source=scripts/release.sh
source scripts/release.sh
scenario=$1
version=1.2.3
archive=/example/registry/target/package/mpblaze-base-1.2.3.crate
export VERSION=$version
revision=original
digest=original
if [[ $scenario == lock-* ]]; then
    scratch=$(mktemp -d)
    cd "$scratch"
    dir=mpblaze-base-$version
    archive=$dir.crate
    mkdir "$dir"
    trap 'rm -f -- Cargo.lock "$dir/Cargo.lock" "$archive"; rmdir "$dir" "$scratch"' EXIT
    entry=$'[[package]]\nname = "mpblaze-base-vector"\nversion = "0.1.0"\ndependencies = [\n "mpblaze-base",\n]\n\n'
    dep=$'[[package]]\nname = "once_cell"\nversion = "1.21.4"\nchecksum = "original"\n'
    printf '%s' "$entry$dep" >Cargo.lock
    member=$dep
    if [[ $scenario != lock-ok ]]; then member=${dep/original/changed}; fi
    printf '%s' "$member" >"$dir/Cargo.lock"
    COPYFILE_DISABLE=1 tar -czf "$archive" "$dir/Cargo.lock"
    if [[ $scenario == lock-tar ]]; then printf '%s' "$dep" >"$dir/Cargo.lock"; fi
    git() { [[ $* == 'cat-file blob original:Cargo.lock' ]] && cat Cargo.lock; }
    archive_cargo() { return 0; }
    if [[ $scenario == lock-package ]]; then package; else check_archive original; fi
    echo 'lock verified'
    exit 0
fi
case $scenario in
    missing) VERSION='' ;;
    mismatch) VERSION=1.2.4 ;;
esac

git() {
    case $1 in
        status) if [[ $scenario == dirty ]]; then echo ' M Cargo.toml'; fi ;;
        symbolic-ref)
            case $scenario in
                bump | downgrade | unstable | drift | branch) echo dev ;;
                bump-detached) return 1 ;;
                *) echo main ;;
            esac
            ;;
        rev-parse) echo "$revision" ;;
        ls-remote) if [[ $scenario == remote ]]; then echo older; else echo "$revision"; fi ;;
        show) cat "${2#HEAD:}.before" ;;
        diff) echo 'version checked' ;;
        *) exit 2 ;;
    esac
}

make() {
    [[ $1 == release-check && -z ${MAKEFLAGS:-} ]]
    echo gate
    if [[ $scenario == changed ]]; then revision=moved; fi
    [[ $scenario != gate ]]
}

checksum() { echo "$digest"; }
tar() { echo mpblaze-base-1.2.3/Cargo.toml; }
check_archive() { [[ $1 == original && $scenario != untracked ]]; }

cargo() {
    if [[ $1 == publish || $scenario == package ]]; then
        [[ $CARGO_TARGET_DIR == /example/registry/target && $CARGO_BUILD_BUILD_DIR == "$CARGO_TARGET_DIR" ]]
    fi
    case "$*" in
        'package --list --locked --offline --frozen')
            echo Cargo.toml
            if [[ $scenario == ignored ]]; then echo docs/docs_local/extra.md; fi
            ;;
        'package --locked --offline --frozen --allow-dirty') echo package ;;
        'test --manifest-path /example/registry/target/package/mpblaze-base-1.2.3/Cargo.toml --locked --offline --frozen '*) echo "${!#}" ;;
        'publish --locked --registry crates-io -p mpblaze-base@1.2.3 --dry-run')
            echo dry-run
            if [[ $scenario == archive ]]; then digest=changed; fi
            if [[ $scenario == late ]]; then revision=moved; fi
            [[ $scenario != dry ]]
            ;;
        'publish --locked --registry crates-io -p mpblaze-base@1.2.3')
            echo upload
            [[ $scenario != fail ]]
            ;;
        'update --offline -p mpblaze-base')
            printf '[[package]]\nname = "mpblaze-base"\nversion = "%s"\n' "$VERSION" >Cargo.lock
            if [[ $scenario == drift ]]; then echo '# changed' >>Cargo.lock; fi
            ;;
        'metadata --format-version 1 --locked --offline --frozen')
            grep -Fxq 'version = "1.2.4"' Cargo.toml
            grep -Fxq 'version = "7.0.0"' Cargo.toml
            ;;
        *) exit 2 ;;
    esac
}

registry() {
    local yanked=false license=Apache-2.0
    if [[ $scenario == wrong-license ]]; then license=MIT; fi
    if [[ $scenario == yanked ]]; then yanked=true; fi
    if [[ $scenario == wrong-sha ]]; then digest=wrong; fi
    printf '{"version":{"crate":"mpblaze-base","num":"1.2.3","license":"%s","yanked":%s,"checksum":"%s"}}\n' "$license" "$yanked" "$digest"
}

MAKEFLAGS=i
case $scenario in
    missing-notice)
        scratch=$(mktemp -d)
        cd "$scratch"
        trap 'rm -f -- LICENSE; rmdir "$scratch"' EXIT
        printf 'fixture\n' >LICENSE
        check_license '{"packages":[{"name":"mpblaze-base","license":"Apache-2.0"}]}'
        exit 0
        ;;
    wrong-manifest)
        check_license '{"packages":[{"name":"mpblaze-base","license":"MIT"}]}'
        exit 0
        ;;
    package)
        check_lock() { cat >/dev/null; }
        cmp() { return 0; }
        package
        exit 0
        ;;
    lock)
        # Check both sides of the projection. No dependency byte may change.
        local_entry=$'[[package]]\nname = "mpblaze-base-vector"\nversion = "0.1.0"\ndependencies = [\n "mpblaze-base",\n]\n\n'
        core=$'[[package]]\nname = "mpblaze-base"\nversion = "1.2.3"\n\n'
        dep=$'[[package]]\nname = "once_cell"\nversion = "1.21.4"\nchecksum = "original"\n'
        source_lock=$core$local_entry$dep
        expected=$core$dep
        printf '%s' "$source_lock" | registry_lock | cmp - <(printf '%s' "$expected")
        for invalid in "" "$expected" "$core$local_entry$local_entry$dep" "${source_lock/0.1.0/0.1.1}"; do
            if printf '%s' "$invalid" | registry_lock >/dev/null 2>&1; then exit 1; fi
        done
        for changed in "${expected/original/other}" "${expected/1.21.4/1.21.5}" "$source_lock" "$core"; do
            if printf '%s' "$source_lock" | registry_lock | cmp -s - <(printf '%s' "$changed"); then exit 1; fi
        done
        exit 0
        ;;
    bump | bump-main | bump-detached | downgrade | unstable | drift)
        scratch=$(mktemp -d)
        cd "$scratch"
        trap 'rm -f -- Cargo.toml Cargo.lock Cargo.toml.before Cargo.lock.before; rmdir "$scratch"' EXIT
        printf '[package]\nname = "mpblaze-base"\nversion = "1.2.3"\n[dependencies.example]\nversion = "7.0.0"\n' >Cargo.toml.before
        printf '[[package]]\nname = "mpblaze-base"\nversion = "1.2.3"\n' >Cargo.lock.before
        cat Cargo.toml.before >Cargo.toml
        VERSION=1.2.4
        if [[ $scenario == downgrade ]]; then VERSION=1.2.2; fi
        if [[ $scenario == unstable ]]; then VERSION=1.2.4-beta; fi
        bump
        exit 0
        ;;
esac
if [[ $scenario == early ]]; then revision=moved; fi
publish original
