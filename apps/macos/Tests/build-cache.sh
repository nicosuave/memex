#!/usr/bin/env bash
# Check where the Mac app's SwiftPM output goes, with a recording `swift`.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$scratch"' EXIT
mkdir -p "$scratch/bin" "$scratch/home"
cat > "$scratch/bin/swift" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$@" > "$SWIFT_ARGUMENTS"
EOF
chmod +x "$scratch/bin/swift"
export PATH="$scratch/bin:$PATH" HOME="$scratch/home" SWIFT_ARGUMENTS="$scratch/arguments"
unset MEMEX_BUILD_CACHE_ROOT

fail() { echo "$1" >&2; exit 1; }
for checkout in one/memex two/memex; do
  mkdir -p "$scratch/$checkout/apps/macos/scripts"
  cp "$ROOT/scripts/swiftpm.sh" "$scratch/$checkout/apps/macos/scripts/"
done
# Print the scratch path one checkout's build uses.
output() {
  "$scratch/$1/apps/macos/scripts/swiftpm.sh" test --filter 'Some Tests'
  [[ $(tail -n 2 "$SWIFT_ARGUMENTS") == $'--filter\nSome Tests' ]] || fail 'SwiftPM options changed'
  awk 'previous == "--scratch-path" { print } { previous = $0 }' "$SWIFT_ARGUMENTS"
}
caches="$HOME/Library/Caches"
one=$(output one/memex)
[[ "$one" == "$caches/memex-build/swiftpm-scratch/memex-"*-memex-app ]] || fail "Unexpected default: $one"
[[ $(output one/memex) == "$one" ]] || fail 'A second build did not reuse the first output'
[[ $(output two/memex) != "$one" ]] || fail 'Two checkouts share mutable output'
[[ $(cat "$one/.mdnb-scratch-owner") == "$scratch/one/memex" ]] || fail 'Missing owner for cleanup'
[[ -f "$one/.mdnb-scratch-last-used" ]] || fail 'Missing last use for cleanup'
mkdir -p "$caches/mdnb"
[[ $(output one/memex) == "$caches/mdnb/swiftpm-scratch/"* ]] || fail 'Ignored the shared cache'
rm -r "$caches/mdnb"
ln -s "$scratch/missing drive/mdnb" "$caches/mdnb"
rm -r "$caches/memex-build"
if "$scratch/one/memex/apps/macos/scripts/swiftpm.sh" build 2>/dev/null; then
  fail 'Built with the build drive missing'
fi
[[ ! -e "$caches/memex-build" ]] || fail 'Wrote elsewhere with the build drive missing'
rm "$caches/mdnb"

export MEMEX_BUILD_CACHE_ROOT="$scratch/other drive"
[[ $(output one/memex) == "$scratch/other drive/swiftpm-scratch/"* ]] || fail 'Ignored the setting'
if MEMEX_BUILD_CACHE_ROOT=relative "$scratch/one/memex/apps/macos/scripts/swiftpm.sh" build 2>/dev/null; then
  fail 'Accepted a relative root'
fi
[[ ! -e "$scratch/one/memex/apps/macos/.build" ]] || fail 'Wrote into the checkout'
echo 'Mac build output stays outside the checkout'
