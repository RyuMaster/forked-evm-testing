#!/bin/sh -e
# Builds the read-scaling fanout image from xaya/taurion-fanout at a PINNED commit plus every patch in
# fanout/patches/*.patch (applied in name order; the build FAILS if one does not apply).
# Tag: tn-fanout:<rev>-p<N> when N patches were applied, tn-fanout:<rev> when none.
# Run on the laptop; the image is local like tn-base. (Until 2026-12 this cloned xaya/taurionui.)
REV="${1:-7aff6f6}"
HERE="$(cd "$(dirname "$0")" && pwd)"
DIR="${TMPDIR:-/tmp}/taurion-fanout-$REV"
if [ ! -d "$DIR" ]; then git clone https://github.com/xaya/taurion-fanout.git "$DIR"; fi
cd "$DIR"
git fetch -q origin
git checkout -q -f "$REV"
git clean -fdq
N=0
for p in "$HERE"/patches/*.patch; do
  [ -e "$p" ] || continue
  git apply --check "$p" || { echo "PATCH DOES NOT APPLY: $p" >&2; exit 1; }
  git apply "$p"
  N=$((N+1))
done
TAG="$REV"; [ "$N" -gt 0 ] && TAG="$REV-p$N"
docker build -t "tn-fanout:$TAG" .
echo "built tn-fanout:$TAG ($N patches)"
