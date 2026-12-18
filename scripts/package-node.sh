#!/usr/bin/env bash
# Package the public ESM entry point and exercise self-resolution after extraction.
set -euo pipefail

version=$(jq -er '.version | select(test("^[0-9]+[.][0-9]+[.][0-9]+$"))' clients/nodejs/package.json)
jq -e '.license == "Apache-2.0" and (.files | contains(["LICENSE", "NOTICE"]))' clients/nodejs/package.json >/dev/null
archive="$PWD/target/mpblaze-node-$version.tar.gz"
files=(package.json example.mjs src/{codec,transport,index}.mjs src/index.d.mts)
scratch=$(mktemp -d "$PWD/target/node-client.XXXXXXXX")
cleanup() {
    local file
    for file in "${files[@]}" LICENSE NOTICE README.md; do
        rm -f -- "$scratch/$file"
    done
    rmdir "$scratch/src" "$scratch"
}
trap cleanup EXIT
# Resolve repository-only references against the commit used for packaging.
export DOC_ROOT
DOC_ROOT="https://github.com/aliaksandr-master/mpblazebase/blob/$(git rev-parse HEAD)"
render_readme() {
    perl -pe '
        s{\]\(\.\./\.\./}{]($ENV{DOC_ROOT}/}g;
        s{\]\(\.\./}{]($ENV{DOC_ROOT}/clients/}g;
        s{\]\((?=(?:\w+\.test|bench|conformance)\.mjs\))}{]($ENV{DOC_ROOT}/clients/nodejs/}g;
    ' clients/nodejs/README.md
}
render_readme >"$scratch/README.md"
COPYFILE_DISABLE=1 tar -czf "$archive" LICENSE NOTICE -C clients/nodejs "${files[@]}" -C "$scratch" README.md
rm -f -- "$scratch/README.md"
tar -xzf "$archive" -C "$scratch"
cmp LICENSE "$scratch/LICENSE"
cmp NOTICE "$scratch/NOTICE"
render_readme | cmp - "$scratch/README.md"
for file in "${files[@]}"; do
    cmp "clients/nodejs/$file" "$scratch/$file"
done
(cd "$scratch" && "$NODE" --input-type=module -e '
    import { version } from "mpblaze"
    import metadata from "./package.json" with { type: "json" }
    if (version !== metadata.version) throw Error("Client version mismatch")
')
"$NODE" "$scratch/example.mjs"
shasum -a 256 "$archive"
