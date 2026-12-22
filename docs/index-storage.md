# Shared immutable index files

New publishing generations store metadata and flat references to immutable segment files. Unchanged segment payloads are not linked or copied into each new generation.

```text
index/
  CURRENT
  generations/<generation>/
    meta.json
    .managed.json
    .storage-format
    .segments.json
    .lease
  segments/
    .lock
    <creating-generation>/<segment-file>
```

`.segments.json` is versioned and maps logical Tantivy filenames to their creating generation. Owner IDs namespace files so independent staging branches cannot collide when they generate the same logical deletion filename. References never form chains.

## Background compaction

Incremental indexing appends segments. Background compaction excludes the three largest by live document count and every segment containing at least 5% of live documents. Once more than eight candidates remain, it looks for at least four whose sizes fall within a factor of two. It merges the group with the most segments, preferring smaller files on ties. This keeps small updates from repeatedly rewriting a much larger previous merge.

The merge runs outside the ingest lease. Before publication, the compactor takes the lease again and checks the inputs against the latest generation. If a refresh only appended segments or changed other segments, the compactor keeps those changes and publishes the completed merge. If a merge input changed, it discards the stale output and marks compaction for retry.

### Deleted documents

A deletion only marks the document. Its bytes stay in the segment until a merge rewrites it, and peer merging can miss a segment indefinitely: a segment that is mostly deleted keeps its original size, so a multi-gigabyte one may never have four peers within a factor of two. On one 17.8 GB index, two such segments held 71% of all deleted documents and 4.45 GB.

When no peer group is due, background compaction therefore rewrites one segment on its own if at least 30% of its documents are deleted and that share of its size is at least 32 MiB. The three-largest and 5% exclusions do not apply. If several qualify, the one with the fewest live documents goes first. A rewritten segment has no deletions left and must lose 30% again before its next rewrite, so each reclaimed document costs copying at most 7/3 live ones, also in the largest segment. Between rewrites a segment can hold just under 30% deleted documents, or less than 32 MiB of them.

A deletion that lands in the segment during its rewrite discards the output, like any changed merge input. To avoid writing gigabytes over and over, that segment then waits an hour before the next attempt, doubling with each failed attempt up to 24 hours. The wait is recorded in `state/compaction-backoff.json` before the rewrite starts, so an attempt that is killed also counts, and starts over when the attempt fails. Other segments and peer merges do not wait. After the wait, the next refresh that publishes a generation makes the segment eligible again. The record is dropped once the segment has been replaced. A missing or unreadable file means that nothing waits.

## Document store

Stored fields are compressed in 16 KiB blocks. New and rebuilt indexes use zstd at its default level; indexes created by Memex 0.41 and older use LZ4. Each segment records its own codec, so segments with different codecs can be read and merged together. A merge writes the codec named in the index metadata.

### Moving an existing index to zstd

An existing index stays on LZ4 until you run:

```sh
memex index compact --recompress
```

This rewrites every LZ4 segment, smallest first, and publishes each one separately. It copies stored documents and does not read transcripts, so records whose transcripts are gone are kept. It also drops deleted documents. It needs free space for the largest segment, and indexing can continue meanwhile. An interrupted run resumes with the remaining segments. If a deletion changes a segment during its rewrite, the command says so and can be run again.

`memex index stats` says how many segments still use LZ4.

Memex 0.41 and older refuse to open the index as soon as the first segment is published. Upgrade every process that uses it first, including the daemon and the desktop app. The command refuses to start while a daemon that does not report zstd support is running, but it cannot check other processes. There is no way back except restoring a copy or rebuilding from transcripts.

Trigram indexes belong to a segment, so run `memex index trigrams` again afterwards if you use them.

See [document store measurements](../benches/reports/docstore-compression.md).

### Reading from object storage

Segment files can be read with range requests, for example from S3 or R2. The end of each store file holds its codec and an index of its blocks. Once a reader has those, fetching a record takes one range: the compressed block that holds it. This is the same for LZ4, zstd and mixed indexes.

- The reader must support zstd. A service that only stores objects and serves ranges does not need to.
- Segment files never change, but compaction replaces them with new ones. Upload the new files, then the metadata that names them, and keep the old files until no reader uses the previous metadata.
- `--recompress` replaces every LZ4 segment, so run it before the first upload. Afterwards it means uploading the index again.

## Publication

A writable directory reads inherited files from the shared store and writes new files locally. Deleting an inherited logical file does not delete its shared physical file. Published views reject writes.

After the index writer finishes, new committed files enter the shared store once. Their local links can remain in the creating generation until it is pruned. The file data and reference/format metadata are made durable before the generation pointer changes. Metadata already durably written by Tantivy is not synchronized a second time. The store guard serializes reference publication and reclamation, not parsing or index construction.

A failed publication leaves the previous `CURRENT` intact until the new reference set is ready. A crash after the pointer changes uses the existing ingestion recovery protocol.

### macOS staging durability

Private ingest generations on eligible local APFS/HFS layouts synchronize Tantivy file writes and interim directory updates with `fsync`. Eligibility requires matching device identities for the index root, generations directory, staging directory, segment store, and retained lease descriptor. Unsupported or cross-device layouts use the original synchronization path; non-macOS behavior is unchanged.

Publication issues one drive-cache flush. The pre-rename lease-file synchronization is an `F_BARRIERFSYNC`: every earlier write on the device, segment payloads, owner/store directory entries, generation metadata, and the manifest/format files, reaches the media before anything written after it, without waiting for the drive cache. If the filesystem rejects the barrier it falls back to `sync_all`. After the generation rename and the `CURRENT` replacement, the index root directory takes the one strict `F_FULLFSYNC`, which makes the payloads, the rename, the pointer, and the generations directory entry durable together. A power loss before that flush can lose the new generation and the pointer flip together, never the pointer without its payloads. Everything after the pointer flip, pruning superseded generations, legacy files, and unreachable shared files, orders its work with `fsync` only; a crash there leaves reclaimable garbage, never an invalid `CURRENT`.

Output descriptors and adoption destinations are checked against the eligible device; changed directory or lease identities abort publication. Copy-fallback synchronization retains its full-strength behavior. Intermediate private Tantivy commits are not independently power-loss durable; the publication boundary is.

Failure-injection tests check synchronization order, unchanged `CURRENT` after a failed barrier, and safe retry. They do not simulate physical power loss.

## Readers and collection

The current generation, leased readers, and live staging generations retain their shared references. Normal pruning removes unleased generations before collecting unreachable shared files. Offline GC also sweeps orphaned files and reports `shared_files_removed`.

Shared generations require a live `.lease`. A reader that observes partial pruning between reading `CURRENT` and acquiring its lease retries against the updated pointer. For a current full-directory generation predating leases, readers and normal pruning lock the immutable `meta.json` instead. See the [generation model](../specs/README.md#indexgenerations).

Each cleanup pass requests its trailing directory `fsync` only after a removal attempt. Current/leased generations and other no-candidate passes skip that synchronization. Attempts count conservatively because recursive deletion can partially succeed before a permission error. Empty shared-owner directory removal also triggers synchronization, even when the file-removal count is zero; dry runs never synchronize. Publication and recovery barriers are unchanged. A crash after failed cleanup can leave unreachable garbage for a later scan to reclaim without invalidating the durable `CURRENT`.

Malformed references, unsupported versions, traversal paths, missing referenced files, and symlinked shared data fail closed. Shared files are reclaimed only when no retained generation or staging manifest references them.

## Compatibility

Term dictionaries are tantivy SSTables (the `quickwit` feature), not FSTs: building them is a fraction of the FST cost and merges follow. An index whose segments carry FST dictionaries is refused at open with an instruction to run `memex index rebuild`; older binaries cannot read SSTable dictionaries. The dictionary format is checked on the first segment when a generation is opened.

Old flat and full-directory indexes remain readable. Their committed files are adopted once when migration is published; the first migration can be slower than a steady-state update. Explicit indexing may publish this format upgrade even when no records changed.

Older binaries cannot read the shared-reference layout. Upgrade every process using an index before migrating it. Do not roll back to an older binary against a migrated index; restore a pre-migration snapshot or rebuild using the older version.

See [shared-segment measurements](../benches/reports/shared-segments-benchmark.md) for migration-excluded latency and paired trace/flamegraph results.
