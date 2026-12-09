#!/bin/sh -e
# Builds the read-scaling fanout image from xaya/taurion-fanout at a PINNED commit, unmodified.
# Run on the laptop; the image is local like tn-base. (Until 2026-12 this cloned xaya/taurionui.)
REV="${1:-7aff6f6}"
DIR="${TMPDIR:-/tmp}/taurion-fanout-$REV"
if [ ! -d "$DIR" ]; then git clone https://github.com/xaya/taurion-fanout.git "$DIR"; fi
cd "$DIR"
git fetch -q origin
git checkout -q "$REV"
docker build -t "tn-fanout:$REV" .
echo "built tn-fanout:$REV"
