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

# MEMEX_BUILD_CACHE_ROOT moves this and the test model cache together. By default
# use the Swift build cache other projects on this Mac already share, if there is one.
# src/test_model_cache.rs applies the same rule.
CACHE_ROOT=${MEMEX_BUILD_CACHE_ROOT:-}
if [[ -z "$CACHE_ROOT" ]]; then
  CACHE_ROOT="$HOME/Library/Caches/mdnb"
  # A link whose drive is missing still counts, so the build stops instead of writing elsewhere.
  [[ -d "$CACHE_ROOT" || -L "$CACHE_ROOT" ]] || CACHE_ROOT="$HOME/Library/Caches/memex-build"
fi
if [[ "$CACHE_ROOT" != /* ]]; then
  echo "MEMEX_BUILD_CACHE_ROOT must be an absolute path: $CACHE_ROOT" >&2
  exit 2
fi

# Each checkout has its own directory, so parallel builds never share mutable output.
name=$(basename "$REPO" | LC_ALL=C tr -c 'A-Za-z0-9._\n-' '_')
identity=$(printf '%s' "$REPO" | shasum -a 256 | cut -c 1-12)
scratch="$CACHE_ROOT/swiftpm-scratch/$name-$identity-memex-app"
mkdir -p "$scratch"
# The shared cache's cleanup reads these to expire idle builds and those whose checkout is gone.
printf '%s\n' "$REPO" > "$scratch/.mdnb-scratch-owner"
touch "$scratch/.mdnb-scratch-last-used"

command=$1
shift
exec swift "$command" --package-path "$ROOT" --scratch-path "$scratch" "$@"
