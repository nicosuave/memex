#!/usr/bin/env bash
# Run SwiftPM for the Mac app with its build output outside the checkout.
# Usage: swiftpm.sh build|test|run [SwiftPM options]
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd -P)
REPO=$(cd "$ROOT/../.." && pwd -P)
if [[ $# -eq 0 ]]; then
  echo "Usage: $0 build|test|run [SwiftPM options]" >&2
  exit 2
fi

# MEMEX_BUILD_CACHE_ROOT moves this and the test model cache together. The default,
# ~/Library/Caches/memex-build, can be a link to another drive.
# src/test_model_cache.rs applies the same rule.
CACHE_ROOT=${MEMEX_BUILD_CACHE_ROOT:-}
[[ -n "$CACHE_ROOT" ]] || CACHE_ROOT="$HOME/Library/Caches/memex-build"
if [[ "$CACHE_ROOT" != /* ]]; then
  echo "MEMEX_BUILD_CACHE_ROOT must be an absolute path: $CACHE_ROOT" >&2
  exit 2
fi
# A link to a drive that is not connected stops the build instead of writing elsewhere.
if [[ -L "$CACHE_ROOT" && ! -d "$CACHE_ROOT" ]]; then
  echo "The build cache links to $(readlink "$CACHE_ROOT"), which is missing. Connect its drive." >&2
  exit 1
fi

# Each checkout has its own directory, so parallel builds never share mutable output.
name=$(basename "$REPO" | LC_ALL=C tr -c 'A-Za-z0-9._\n-' '_')
identity=$(printf '%s' "$REPO" | shasum -a 256 | cut -c 1-12)
scratch="$CACHE_ROOT/swiftpm-scratch/$name-$identity-memex-app"
mkdir -p "$scratch"

command=$1
shift
exec swift "$command" --package-path "$ROOT" --scratch-path "$scratch" "$@"
