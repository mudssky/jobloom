#!/usr/bin/env bash
# Build release archives in a new directory. The public Go module is versioned
# by its go/vX.Y.Z tag; archives use the exact same version in --version.
set -euo pipefail
version=${1:?expected X.Y.Z}
[[ $version =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] || exit 2
mkdir "${2:?expected a new output directory}"
out=$(cd "$2" && pwd)
cd "$(dirname "$0")/../go"
export CGO_ENABLED=0 GOWORK=off
flags="-s -w -X github.com/mudssky/jobloom/go/internal/cli.buildVersion=$version"

# Collect the modules linked for this target, not test dependencies or the
# host platform's graph. The console already embeds its own license files.
cli_notices() {
    printf 'Go standard library\n\n'
    cat "$(go env GOROOT)/LICENSE"
    go list -mod=readonly -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' ./cmd/jobloom |
        LC_ALL=C sort -u |
        while read -r module revision dir; do
            [[ -n "$module" ]] || continue
            printf '\n\n%s %s\n' "$module" "$revision"
            [[ -f "$dir/LICENSE" || -f "$dir/LICENSE.txt" ]] || { echo "Missing license: $module" >&2; exit 1; }
            for file in "$dir"/{LICENSE*,*-LICENSE,COPYRIGHT*,NOTICE*}; do
                [[ -f "$file" ]] || continue
                printf '\n%s\n' "${file##*/}"
                cat "$file"
            done
        done
}

for os in linux darwin windows; do
    for arch in amd64 arm64; do
        name="jobloom-${version}-$os-$arch"
        binary=jobloom
        if [[ $os == windows ]]; then binary=jobloom.exe; fi
        mkdir "$out/$name"
        cp ../LICENSE "$out/$name/LICENSE"
        GOOS="$os" GOARCH="$arch" go build -mod=readonly -trimpath -buildvcs=false \
            -ldflags "$flags" -o "$out/$name/$binary" ./cmd/jobloom
        GOOS="$os" GOARCH="$arch" cli_notices > "$out/$name/THIRD-PARTY-NOTICES.txt"
        if [[ $os/$arch == "$(go env GOHOSTOS)/$(go env GOHOSTARCH)" ]]; then
            "$out/$name/$binary" --version --json | python3 -c '
import json, sys
data = json.load(sys.stdin)
if data != {"name": "jobloom", "version": sys.argv[1], "spec_version": "v1"}:
    sys.exit("unexpected CLI version")' "$version"
        fi
        if [[ $os == windows ]]; then
            (cd "$out" && zip -qr "$name.zip" "$name")
        else
            tar -czf "$out/$name.tar.gz" -C "$out" "$name"
        fi
    done
done
(cd "$out" && sha256sum ./*.tar.gz ./*.zip > SHA256SUMS && sha256sum -c SHA256SUMS)
