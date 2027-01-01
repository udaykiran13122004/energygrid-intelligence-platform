#!/usr/bin/env bash

set -euo pipefail
umask 077

if [[ $# -ne 2 ]]; then
    echo "Usage: build_release.sh VERSION OUTPUT_DIRECTORY" >&2
    exit 1
fi

VERSION="$1"
OUTPUT="$2"

if [[ ! "$VERSION" =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-rc\.[1-9][0-9]*)?$ ]]; then
    echo "Invalid release version" >&2
    exit 1
fi

ROOT="$(git rev-parse --show-toplevel)"
cd "$ROOT"

if [[ -e "$OUTPUT" || -L "$OUTPUT" ]]; then
    echo "Output directory already exists" >&2
    exit 1
fi

if [[ ! -d "$(dirname "$OUTPUT")" ]]; then
    echo "Output parent directory does not exist" >&2
    exit 1
fi

COMMIT="$(git rev-parse HEAD)"
NAME="energygrid-$VERSION"

mkdir -m 700 -- "$OUTPUT"

ARCHIVE="$OUTPUT/$NAME.tar.gz"

git archive \
    --format=tar \
    --prefix="$NAME/" \
    "$COMMIT" \
    | gzip -n -9 \
    > "$ARCHIVE"

gzip -t "$ARCHIVE"

echo "Release version: $VERSION"
echo "Git commit: $COMMIT"
echo "Archive: $ARCHIVE"

sha256sum "$ARCHIVE"

echo "PASS: Release archive generated"
