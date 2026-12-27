#!/usr/bin/env bash
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
case "${1:-}" in
    "") mode=fast ;;
    --deep) mode=deep ;;
    --traces)
        mode=traces
        mkdir "${2:?provide a new output directory for traces}"
        traces=$(cd "$2" && pwd)
        ;;
    *) echo "usage: $0 [--deep | --traces DIR]" >&2; exit 2 ;;
esac
work=$(mktemp -d "${TMPDIR:-/tmp}/memex-tlc.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
cd "$work"

# Upstream overwrites the v1.8.0 jar. The versioned TLA+ extension
# archives the same jar (tlaplus/tlaplus cc8aa01).
extension_version=2026.12.242030
digest=9b36e67cd0e1200c7c9cb7cb33ee3b23ace9df55d15e90a9a939f04a5a771ea1
if [[ -n ${TLA2TOOLS_JAR:-} ]]; then
    cp "$TLA2TOOLS_JAR" tla2tools.jar
else
    curl --fail --silent --show-error --location --retry 3 \
        "https://open-vsx.org/api/tlaplus/vscode-ide/$extension_version/file/tlaplus.vscode-ide-$extension_version.vsix" \
        -o tla.vsix
    unzip -p tla.vsix extension/tools/tla2tools.jar > tla2tools.jar
fi
if command -v sha256sum >/dev/null; then
    sha256sum -c <<< "$digest  tla2tools.jar"
else
    shasum -a 256 -c <<< "$digest  tla2tools.jar"
fi

check_model() {
    java -XX:+UseParallelGC -Xmx1g -cp tla2tools.jar tlc2.TLC \
        -workers 2 -cleanup -difftrace -noGenerateSpecTE "$@"
}

# A broken guard must produce the expected counterexample. Syntax errors,
# timeouts and violations of a different property are test failures.
check_mutation() {
    local model=$1 guard=$2 property=$3 status=0
    local expected=12 message="Invariant $property is violated."
    if [[ $property == Converges ]]; then
        expected=13
        message="Temporal property $property was violated."
    fi
    sed "s/^CONSTANT $guard = TRUE$/CONSTANT $guard = FALSE/" "$model.cfg" > broken.cfg
    check_model -config broken.cfg "$model" > mutation.log 2>&1 || status=$?
    if [[ $status != "$expected" ]] || ! grep -Fq "$message" mutation.log; then
        cat mutation.log >&2
        echo "Expected $model to violate $property without $guard" >&2
        exit 1
    fi
    echo "$model without $guard violated $property as expected"
}

if [[ $mode == traces ]]; then
    cp "$root/specs/"{IngestRecovery,IngestTrace}.tla .
    for revision in 1 2 3; do
        for cut in analytics lexical vectors complete checkpoint; do
            cat > IngestTrace.cfg <<EOF
INIT Start
NEXT Step
CONSTANTS MaxCrashes = 1 CleanReplay = TRUE ResumeDeletion = TRUE
          Cut = "$cut" Revision = $revision
INVARIANT NotRecovered
EOF
            trace="$traces/$revision-$cut.json"
            status=0
            check_model -dumpTrace json "$trace" IngestTrace > witness.log 2>&1 || status=$?
            if [[ $status != 12 || ! -s $trace ]] || ! grep -Fq 'Invariant NotRecovered is violated.' witness.log; then
                cat witness.log >&2
                exit 1
            fi
            echo "Generated $revision-$cut.json"
        done
    done
    exit 0
fi

suffix=
if [[ $mode == deep ]]; then suffix=.deep; fi
for model in IngestRecovery IndexGenerations VectorBackfill DiscoveryConvergence CheckpointMigration CompactionProgress; do
    cp "$root/specs/$model.tla" .
    cp "$root/specs/$model$suffix.cfg" "$model.cfg"
    check_model "$model"
done
if [[ $mode == deep ]]; then exit 0; fi

check_mutation IngestRecovery CleanReplay VectorsLive
check_mutation IngestRecovery ResumeDeletion Converges
check_mutation IndexGenerations ValidateInputs LogicalContents
check_mutation IndexGenerations RequireLease Readable
check_mutation IndexGenerations PinBase Readable
check_mutation VectorBackfill RefreshSnapshot LiveVectors
check_mutation VectorBackfill ProtectFirstRun LiveVectors
check_mutation VectorBackfill CheckShape CompatibleVectors
check_mutation DiscoveryConvergence CaptureEarly JournalCovered
check_mutation DiscoveryConvergence RetryDeferred Converges
check_mutation CheckpointMigration ProtectReset SoleAuthority
check_mutation CheckpointMigration RecheckLegacy ReaderConsistency
check_mutation CheckpointMigration KeepImported SoleAuthority
check_mutation CompactionProgress RememberDebt WorkRetained
check_mutation CompactionProgress RecheckLatest WorkRetained
