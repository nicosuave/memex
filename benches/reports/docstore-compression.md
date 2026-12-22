# Document store measurements

Measured on 2026-12-21 on a private copy of one live index: 4,620,358 live and 830,633 deleted documents in 25 segments, 17.78 GB, LZ4 with 16 KiB blocks. The largest segment holds 87% of the live documents. The host has 36 cores and 256 GB of memory and was shared with other work, so CPU time and the best run are more reliable than single wall times. GB is 10^9 bytes.

## Size

Every segment was rewritten by a Tantivy merge, which also drops its deleted documents.

| Index | Document store | Whole index |
|---|---:|---:|
| As found, LZ4 16 KiB with deleted documents | 13.41 GB | 17.78 GB |
| After background reclamation, LZ4 16 KiB | 9.84 GB | 13.66 GB |
| All deleted documents dropped, LZ4 16 KiB | 9.37 GB | 13.01 GB |
| **zstd, 16 KiB** | **5.96 GB** | **9.60 GB** |
| zstd, 32 KiB | 5.75 GB | 9.38 GB |
| zstd, 64 KiB | 5.56 GB | 9.20 GB |
| zstd, 128 KiB | 5.38 GB | 9.02 GB |

Storing a repeated tool output once was measured by writing all live documents to a new store with and without it. 1,797,741 of 1,956,537 tool outputs equal their text.

| Store | Both strings | Stored once | Saved |
|---|---:|---:|---:|
| LZ4, 16 KiB | 9.37 GB | 8.22 GB | 1.15 GB (12.3%) |
| zstd, 16 KiB | 5.96 GB | 5.87 GB | 0.09 GB (1.5%) |
| zstd, 128 KiB | 5.38 GB | 5.27 GB | 0.11 GB (2.1%) |

Merges copy stored documents unchanged, so an existing index would get this only for new records. Memex does not do this: with zstd the saving is too small to justify a value that every reader has to interpret. The indexing rows marked "stored once" below used it.

## Reads

The same 2,000 random records, 150 sessions drawn by record (800,216 records in total) and 25 queries on each index, warm, four interleaved rounds. Each cell is the lowest median wall time and the lowest mean CPU time of the four rounds. All runs returned the same number of records, hits and characters.

| Index | Record by ID | Session | Top 20 |
|---|---:|---:|---:|
| As found, LZ4 16 KiB | 0.68 / 0.53 ms | 6.8 / 36.9 ms | 39.0 / 37.0 ms |
| LZ4, 16 KiB, no deleted documents | 0.61 / 0.50 ms | 10.1 / 34.3 ms | 33.6 / 31.8 ms |
| **zstd, 16 KiB** | 0.58 / 0.49 ms | 12.0 / 52.6 ms | 33.7 / 32.6 ms |
| zstd, 32 KiB | 0.62 / 0.51 ms | 12.3 / 53.6 ms | 33.3 / 32.1 ms |
| zstd, 64 KiB | 0.60 / 0.49 ms | 12.4 / 55.2 ms | 34.9 / 32.1 ms |
| zstd, 128 KiB | 0.67 / 0.52 ms | 12.5 / 57.8 ms | 31.8 / 32.4 ms |

Finding a record dominates reading it. Reading one document from the store alone, without a block cache, 5,000 random documents:

| Store | Median | p95 | Mean uncompressed block per record |
|---|---:|---:|---:|
| LZ4, 16 KiB | 6 µs | 14–15 µs | 32 KB |
| zstd, 16 KiB | 11 µs | 28 µs | 32 KB |
| zstd, 128 KiB | 48–56 µs | 76–151 µs | 160 KB |

A block closes after the record that crosses its limit, so large records make the mean exceed the limit.

## Writes

Indexing 100,000 records into an empty index with the default writer, three interleaved rounds:

| Settings | Wall | CPU | Document store |
|---|---:|---:|---:|
| LZ4, 16 KiB, both strings | 2.3 s | 11.4–11.6 s | 241.5 MB |
| zstd, 16 KiB, stored once | 2.3–2.4 s | 11.9–12.2 s | 157.0 MB |
| zstd, 128 KiB, stored once | 2.0–2.2 s | 10.6–10.8 s | 145.8 MB |

Rewriting the largest segment (4.02 million live documents) took 71 s of CPU with LZ4 and 116–129 s with zstd; LZ4 finished in 67 s wall. Background reclamation of the copy ran three single-segment rewrites of 6, 15 and 9 s and left the largest segment alone.

## Content check

`memex index compact`, then `memex index compact --recompress`, took the copy from 17.78 to 9.60 GB. A hash over all fields of all 4,620,358 live records was the same before and after.

## Choice

zstd with 16 KiB blocks. 128 KiB would save another 0.57 GB, 6% of the index, but every isolated record read would decompress five times as much and, on a remote index, fetch about five times as many bytes.
