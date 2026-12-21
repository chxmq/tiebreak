#!/bin/bash
# Build SeaweedFS from the official repository at an exact commit, for the Tiebreak recall and fix tests.
#
# Usage:
#   bash scripts/build_prefix_stores.sh <label> <40-hex commit>      fetch exactly that commit
#   bash scripts/build_prefix_stores.sh <release tag> <40-hex commit> fetch the tag, fail unless it is that commit
#   bash scripts/build_prefix_stores.sh <release tag>                 fetch the tag, unverified (prints the commit)
#   GOOS=linux GOARCH=arm64 bash scripts/build_prefix_stores.sh ...   static Linux build (CGO_ENABLED=0)
#
# Output (native):  build/bin-seaweedfs-<label>/weed, plus build/seaweedfs-<label>.sha (commit),
#                   build/seaweedfs-<label>.go-version and build/seaweedfs-<label>.sha256 (binary hash).
# Output (GOOS/GOARCH set): the same files under build/<goos>-<goarch>/, e.g. build/linux-arm64/bin-seaweedfs-<label>/.
# tiebreak/core/stores.py registers every build/bin-seaweedfs-<label>/weed as the store "seaweedfs-<label>".
# The label is sanitised: every character outside [A-Za-z0-9._-] becomes '_'.
# Network: the fetch reaches github.com, and go build downloads modules (verified against sum.golang.org).
#
# Known commits (from build/seaweedfs-*.sha and the source checkouts; also in pins.json):
#   label                              commit                                    notes
#   4.51                               153ab668c99731a6d29492bf6c61d0b4fa701101  tag 4.51; pre-fix build for #12208
#   4.53                               4ab66fb76da83700739f5839e62fcaf15fb7d02a  tag 4.53; same commit as the
#                                                                                Homebrew 4.53 bottle; has #12619
#   fix-versioned-conditional-delete   3694c5c43cbcc714b3cd3ffaf6710ed4f65f7383  candidate fix branch for #12619
#                                                                                (branch since deleted upstream)
#   fix-latest                         814baf7dc4508fb07aed9958c82ee1b5f64d05ef  later candidate fix commit
# The merged upstream fix for #12619 is PR #12624, squash-merged as 45cd6033a (short hash only: the full hash is
# not recorded on this machine) and first released in 4.54. Pass the full 40-hex hash once you have looked it up.
# Labels named in older notes but never built here, so no commit is recorded:
#   4.52 (SeaweedFS #12453, versioned If-None-Match PUT racing a DELETE; fixed in 4.53)
#   4.48 (#11756/PR #11780, PR #11882, PR #11773)
#
# The binaries used for the results were built without -trimpath, so a rebuild will not match their sha256 byte for
# byte. Compare commits instead: `go version -m <binary>` prints the embedded vcs.revision.
#
# Examples:
#   bash scripts/build_prefix_stores.sh 4.53 4ab66fb76da83700739f5839e62fcaf15fb7d02a
#   bash scripts/build_prefix_stores.sh fix-versioned-conditional-delete 3694c5c43cbcc714b3cd3ffaf6710ed4f65f7383
#   GOOS=linux GOARCH=arm64 bash scripts/build_prefix_stores.sh 4.53 4ab66fb76da83700739f5839e62fcaf15fb7d02a
set -euo pipefail

REPO="https://github.com/seaweedfs/seaweedfs"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BASE="$ROOT/build"

die() { echo "error: $*" >&2; exit 1; }
sha256() { if command -v shasum >/dev/null 2>&1; then shasum -a 256 "$@"; else sha256sum "$@"; fi; }

[ $# -ge 1 ] && [ $# -le 2 ] || { sed -n '4,8p' "$0" >&2; exit 2; }
RAW="$1"
WANT="${2:-}"
LABEL="${RAW//[^A-Za-z0-9._-]/_}"
[ -n "$LABEL" ] || die "empty label"
if [ -n "$WANT" ] && ! [[ "$WANT" =~ ^[0-9a-f]{40}$ ]]; then
  die "the commit must be 40 lowercase hex characters, got '$WANT'"
fi
IS_TAG=0
if [[ "$RAW" =~ ^[0-9]+\.[0-9]+(\.[0-9]+)?$ ]]; then IS_TAG=1; fi
if [ -z "$WANT" ] && [ "$IS_TAG" = 0 ]; then
  die "'$RAW' is not a release tag: give the exact 40-hex commit as the second argument"
fi

# Native build, or a cross build into build/<goos>-<goarch>/ with cgo off (static binary).
if [ -n "${GOOS:-}" ] || [ -n "${GOARCH:-}" ]; then
  GOOS="${GOOS:-$(go env GOOS)}"
  GOARCH="${GOARCH:-$(go env GOARCH)}"
  [[ "$GOOS" =~ ^[a-z0-9]+$ && "$GOARCH" =~ ^[a-z0-9]+$ ]] || die "bad GOOS/GOARCH '$GOOS/$GOARCH'"
  export GOOS GOARCH CGO_ENABLED=0
  OUT="$BASE/$GOOS-$GOARCH"
else
  OUT="$BASE"
fi
mkdir -p "$OUT"

# Source checkout, shared by native and cross builds of the same label. Reused only if clean.
SRC="$BASE/src-seaweedfs-$LABEL"
if [ -d "$SRC" ]; then
  [ -z "$(git -C "$SRC" status --porcelain)" ] || die "$SRC has local changes; move it away and run again"
  HAVE="$(git -C "$SRC" rev-parse HEAD)"
  echo "reusing $SRC at $HAVE"
else
  TMP="$SRC.partial.$$"
  trap 'rm -rf "$TMP"' EXIT
  git init -q "$TMP"
  git -C "$TMP" remote add origin "$REPO"
  if [ "$IS_TAG" = 1 ]; then
    git -C "$TMP" fetch -q --depth 1 origin "refs/tags/$RAW"
  else
    git -C "$TMP" fetch -q --depth 1 origin "$WANT"
  fi
  git -C "$TMP" checkout -q --detach FETCH_HEAD
  mv "$TMP" "$SRC"
  trap - EXIT
  HAVE="$(git -C "$SRC" rev-parse HEAD)"
fi

if [ -n "$WANT" ]; then
  [ "$HAVE" = "$WANT" ] || die "$SRC is at $HAVE, expected $WANT"
else
  echo "warning: unverified build of tag $RAW at $HAVE; pass that commit as the second argument to pin it" >&2
fi

BIN="$OUT/bin-seaweedfs-$LABEL"
LOG="$OUT/build-seaweedfs-$LABEL.log"
mkdir -p "$BIN"
(cd "$SRC" && go build -trimpath -o "$BIN/weed" ./weed) > "$LOG" 2>&1 || die "build failed, see $LOG"

printf '%s\n' "$HAVE" > "$OUT/seaweedfs-$LABEL.sha"
{ go version; echo "target $(go env GOOS)/$(go env GOARCH) CGO_ENABLED=$(go env CGO_ENABLED) -trimpath"; } \
  > "$OUT/seaweedfs-$LABEL.go-version"
(cd "$ROOT" && sha256 "${BIN#"$ROOT"/}/weed") > "$OUT/seaweedfs-$LABEL.sha256"
echo "built SeaweedFS $LABEL at $HAVE -> ${BIN#"$ROOT"/}/weed"
cat "$OUT/seaweedfs-$LABEL.sha256"
