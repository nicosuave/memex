# Memex publication protocols

Run `bash scripts/check-tla.sh` from the repository root with Java 21, Bash,
curl and unzip. The script extracts the pinned TLA+ tools jar from a versioned
TLA+ extension on Open VSX, checks its SHA-256 and runs TLC in a temporary
directory. For offline use set
`TLA2TOOLS_JAR` to the absolute path of the same jar. CI runs this command
on pull requests and pushes to main. The [scheduled workflow](../.github/workflows/protocols.yml)
runs `bash scripts/check-tla.sh --deep` nightly and on manual dispatch.

TLC explores each model with its `.cfg` or `.deep.cfg` settings.
The models are hand-written abstractions. When changing publication order,
locking or recovery, update the corresponding actions and keep a Rust
regression test for each counterexample that can occur in the implementation.

| Bound | Pull request | Nightly |
| --- | --- | --- |
| Ingest crashes | 2 | 3 |
| Concurrent readers | 2 | 3 |
| Backfill crashes and configuration changes | 1 each | 2 each |
| Discovery edits and whole-refresh failures | 2 and 1 | 4 and 2 |
| Migration crashes | 1 | 4 |
| Compaction trigger, minimum peers, ceiling, faults | 4, 3, 6, 1 | 9, 4, 12, 3 |

## Checking the Rust implementation

```bash
scratch=$(mktemp -d)
export MEMEX_TLC_TRACES="$scratch/traces"
bash scripts/check-tla.sh --traces "$MEMEX_TLC_TRACES"
mbx test --locked --lib replay_tlc_publications -- --ignored
rm -r "$scratch"
MEMEX_DIFF_SEED=1 MEMEX_DIFF_SEEDS=8 MEMEX_DIFF_STEPS=24 \
  mbx test --locked --lib seeded_refreshes_match_clean_rebuilds
```

[IngestTrace](IngestTrace.tla) restricts IngestRecovery to one transcript
and an unchanged witness session. TLC finds a path to recovery by violating
`NotRecovered` for each append, replacement and deletion at five cuts.
The [Rust replay](../src/ingest/protocol_replay.rs) exits a child process
after intent, analytics, lexical publication, vector publication or analytics
completion. It exits a second child immediately after checkpoint commit.
The parent compares persisted records and IDs, vector membership, session
labels and counts, allocator, file offsets and fingerprints, and pending
intent at the crash and recovery boundaries, then reruns an ordinary refresh.
These are process exits without Rust cleanup. They do not simulate power loss.
The test uses existing vectors and disables new embeddings.

[Differential tests](../src/ingest/differential_tests.rs) compare temporary
Claude transcript indexes against clean rebuilds after targeted and full
refreshes, missed hints, partial lines, file edits, moves and process exits.
They compare logical records, analytics sessions and file checkpoints, and
check physical ID uniqueness independently because rebuilds can renumber IDs.
Ordinary tests run two seeds with nine edits each. Nightly runs use eight
new seeds. Reproduce a failure with the seed and step count in the test output.

## IngestRecovery

One ingest lease serializes refreshes. A transcript can grow and then be
replaced or deleted. A database session can change or disappear and its
database can become unavailable once. The empty-index guard assumes a
published generation and an additional progress-only checkpoint. Rust
tests cover a missing generation and preservation of that checkpoint.
Source edits and the outage can happen during publication. Up to two
crashes can interrupt the same refresh, including its recovery.

| Action | Implementation |
| --- | --- |
| `Intent` | [Discovery and replay](../src/ingest/discovery.rs) and [commit before writer authorization](../src/ingest/execution.rs) |
| `Analytics`, `PublishLexical`, `PublishVectors` | [Writer and recovery](../src/ingest/publication.rs) |
| `Complete`, `CommitDelta` | [Analytics completion](../src/ingest/execution.rs) and [checkpoint transaction](../src/ingest/checkpoint.rs) |

The model checks ID allocation and uniqueness across stores, checkpoint
coverage outside pending scopes, retention of deferred scopes and live
vectors, and vector references whenever no vector repair is pending.
It checks convergence under fair refresh retries and eventual database
recovery. The catalog represents message membership. The two embedding
modes cover synchronous embedding and cleanup. Replay of an interrupted
mixed append and deletion can enable embedding in cleanup mode.
Budgeted embedding, background backfill and model migration are outside
this model. SQLite transactions and individual pointer flips are atomic.

## IndexGenerations

Two readers each open and release a snapshot. An append and a deletion
can race one detached merge. The deletion hits a merge input or an
unrelated segment. A separate logical history checks the contents of both
the visible and durable generations. The model also checks admission of
valid merges, compactor and reader snapshots, physical file reachability
and eventual reclamation with fair cleanup. A process exit after a pointer
flip leaves readers alive. The model allows a new writer to prepare while
the previous pointer is still awaiting a flush.

[Compaction](../src/index/compaction.rs) validates its inputs under the
ingest lease. [Publication and pruning](../src/index.rs) use a store guard
and generation leases. [Shared storage](../src/index/storage.rs) identifies
files by owner and component. The model starts with a staged compaction
and ends after its race or a reboot, reader activity and cleanup. It assumes
unique generation names, reliable locks, and the [publication barrier](../docs/index-storage.md)
ordering payloads before the pointer. It does not simulate physical media
or legacy index migration.

## VectorBackfill

[Backfill](../src/vector_backfill.rs) queues a snapshot, acquires the embedding
lease, rereads the published index, resumes compatible batches and publishes
a vector generation before removing the checkpoint. Appends can race it.
Replacements and deletions require the same lease even before the first save.
TLC checks that saved vectors refer to live IDs with the intended model and
width, reusable batches survive interruption, and fair retries eventually
cover all embeddable records. The target is a detected configuration.
A remote width change without a configured dimension may only become
observable when a worker runs.

## DiscoveryConvergence

[Discovery](../src/ingest/discovery.rs) uses two independent drivers in
the model. The watcher can miss events, overflow or fail a batch. Periodic
walks still run during targeted work. A journal reader captures its cursor
before discovery and falls back to a walk on a gap. Both must preserve
deferred filenames without checkpoints, including when a root returns
between enumeration and settlement. TLC checks cursor coverage, retry
and hint preservation, and convergence after bounded edits and failures.
The model assumes continued refresh attempts, eventual root availability,
and journal intervals that either identify the changes or report a gap.
It abstracts wall-clock backoff into ticks and does not emulate FSEvents.

## CheckpointMigration

[Checkpoint authority](../docs/checkpoint-storage.md) can move from legacy
files or v1 to SQLite v2. TLC checks the authoritative documents, archived
imports, concurrent reader decisions and explicit reset through interruptions.
It requires invalid combinations to remain rejected until an explicit reset,
and interrupted legitimate work to settle under retries. Sidecars are opaque
tokens. SQLite commits and synchronized marker replacements are atomic.

## CompactionProgress

The [scheduler](../src/machine.rs) can lose a launch opportunity, start
duplicate children or see a child fail. [Publication](../src/ingest/publication.rs)
records pending work before exposing an eligible generation.
[Compaction](../src/index/compaction.rs) merges one tier, or rewrites one segment
with many deletions, outside the ingest lease and rechecks the latest generation before clearing that marker.
TLC checks progress under sustained writes, admission of refused appends
after a merge, and eventual drainage when writes stop. It assumes continued
refresh attempts, fair access to recurring lease windows, bounded faults and
a mergeable byte tier whenever the modeled count reaches the trigger. The
model scales down the 4096-segment ceiling and abstracts actual segment sizes.
It covers tier merges only. Rewrites of a single segment are not modeled: they
run when no tier is due, and one that was discarded waits before it counts as
pending work again.

## Negative controls

The runner also disables one guard at a time in temporary configurations.
Each run must return the TLC violation code and name the expected property.

| Disabled guard | Expected counterexample |
| --- | --- |
| `CleanReplay` | `VectorsLive` fails when replay replaces the original IDs after a lexical-only append. |
| `ResumeDeletion` | `Converges` fails after a crash between deleting the last lexical record and publishing vector cleanup. |
| `ValidateInputs` | `LogicalContents` fails when a stale merge resurrects a deleted record. |
| `RequireLease` | `Readable` fails when a reader opens a generation during partial pruning. |
| `PinBase` | `Readable` fails when pruning removes the compactor's base before rebase. |
| `RefreshSnapshot` | `LiveVectors` catches a stale snapshot opened before acquiring the embedding lease. |
| `ProtectFirstRun` | `LiveVectors` catches replacement during the first backfill. |
| `CheckShape` | `CompatibleVectors` catches incompatible resumed batches. |
| `CaptureEarly` | `JournalCovered` catches a cursor that skips a concurrent change. |
| `RetryDeferred` | `Converges` fails when the only event for a deferred file is behind the cursor. |
| `ProtectReset` | `SoleAuthority` catches obsolete sidecars becoming authoritative during reset. |
| `RecheckLegacy` | `ReaderConsistency` catches a sidecar read across an authority change. |
| `KeepImported` | `SoleAuthority` catches a second v1 import of stale sidecars. |
| `RememberDebt` | `WorkRetained` catches losing a scheduler call after publication. |
| `RecheckLatest` | `WorkRetained` catches a worker clearing the marker for a newly eligible tier. |
