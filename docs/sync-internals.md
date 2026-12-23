# Sync internals

How [sync](sync.md) works inside. You need none of this to use it.

## What is stored

Memex already stores its index as immutable segments. Pushing copies the segment files the depot
does not have, then publishes one **head** that lists the machine's complete current index. There
is no second indexing pass and no record of what was pushed to keep locally: the head is that
record. The machine only remembers a few things to save time, such as when it last measured usage.

```
heads/<machine>/<generation>                   what is current, one JSON object
blobs/<machine>/<generation>-<hash>/<part>     segment bytes, in parts of 8 MiB
```

A machine's other data is cut into pieces that stop changing once they are old: a week of
sessions or usage, a run of 8,192 embeddings. A push sends only the pieces that changed, and a
reader fetches only those it lacks, when a question first needs that kind. The pieces hold
versioned records in a format of their own, not database rows, so machines can run different
versions of Memex.

## Tags and projects

Tags and projects are the one thing you write yourself, so they work differently. Each change is an
edit: which session, which tag or project, what it became, and when. Removing a tag is an
edit too. For each tag and project the latest edit wins, so machines can merge edits in any order
and agree. A machine with a `full` token first takes over the other trusted machines' edits, then
publishes all it knows. The depot records which heads came from such a token. Edits from any other
machine count only for sessions that no other machine has, not even as the parent of one of its
own. The depot cannot tell which of two machines had a session first, so while both publish it,
neither can tag it without a `full` token. Which edits count depends only on what the depot holds:
not on what a reader saw before, or on which machine it asks for.

## Data from SQLite

No SQLite file is ever uploaded. A machine exports what its databases hold, session lists, edits and
usage, as the pieces described above.

A reader keeps the other machines' session lists and the edits that count in one local database, and
downloads only the pieces that changed. Sessions and edits are
replaced in one transaction, so processes that read at the same time always find a complete copy,
as one of them asked for it.

Usage is priced by the machine that measured it, before adding up, because some models charge
more for large requests. A newer price list on the reading machine does not change it.

## Searching

The depot never opens an index. It checks tokens, stores objects, and serves byte ranges.
Searches run on the machine that asks, with the same ranking as a local search. A search reads
only the parts of the index that its words need, in few rounds of parallel requests: where things
are, the words' dictionary entries, where the words occur, and the records it found. This is also
true of the first search on a new machine, which does not download whole columns first.

What a search read is kept in `sync/cache/pages`, so repeating it only asks the depot what is
published. It never goes stale, because blobs never change. Up to 512 MB are kept. After that, new
pages take the place of those not used for the longest time, and pages of blobs that no machine
publishes any more are dropped. Reading sessions and records, and searching by meaning, first
download the columns that they read and keep them in `sync/cache` too.

Searching by meaning compares the query with every published embedding, so it needs all of
them: about 390 MB for a million embeddings of 384 dimensions. The first such search downloads
them, and later ones only what changed. Up to 512 MB are kept on disk. Embeddings beyond that are
downloaded for each search and never written, because swapping them in and out would wear out the
disk and save nothing. Filters are applied before comparing, so a filtered search finds the
nearest of all records that pass.

## Uploading

A small push is two objects: one blob and one head. Segments of 8 MiB or more get a
blob each. A push with nothing new writes nothing.

## Many small machines

Hundreds of finished sandboxes would mean hundreds of tiny indexes to
open. When at least 16 machines have published nothing for an hour, a machine with a `full` token
merges them into one shared index as part of its next push. The depot then deletes the originals,
leaving a mark of a few bytes in place of each machine's next head. If a deletion fails, the next
merge or cleanup repeats it, and until then nothing is counted or merged twice.
Results keep their machine names, and a sandbox that comes back simply publishes again.
`memex sync fold` does the same on demand. Machines with more than 64 MiB are never merged.

## Commits

A host provides four operations: create if absent, read, list, delete. Each machine
writes only its own heads, and a head is created only if that generation does not exist, so
machines never contend and no lock, lease, or database is needed. The depot refuses a head whose
blobs are incomplete.

Pushes of the same index take turns on that machine. A push reads the index only after it has seen
the head it is going to replace, and again if another push gets there first. So a slow push never
replaces a newer index with an older one.

## Cleanup

A blob that a new head no longer uses is kept for an hour, so that searches already
running can finish. The machine's first push after that deletes it, even if there is nothing new to
publish. Every sixteenth push also deletes parts left by uploads that never finished. Once a day, a
machine with a `full` token cleans up after all machines, including merged ones and those that no
longer push. Cleaning up publishes nothing and can be interrupted or repeated at any time.

Deleting is safe without a lock, even if a server stalls between looking and deleting. A blob is
named after the generation that will use it first, and three rules hold:

1. *A head may only add blobs named after its own generation.* All others it must take over from
   the head it replaces.
2. *Generations never start over.* Removing or merging a machine puts a mark in the place of its
   next head. The machine continues after the mark, with no blobs to take over.
3. *A machine's newest head or mark is never deleted.*

Say generation 16 exists and does not use a blob named after generation 16 or earlier. By rule 1,
generation 17 can neither add that blob nor take it over, and so on for every later one. The blob is
unused forever, so it does not matter how long ago the cleanup looked. A blob for generation 17 may
be about to be used, so a cleanup that saw only generation 16 leaves it alone.

This relies on each generation being created once. Older heads are deleted, so a push that stalled
could fill the place of one. By rule 3 there is a newer head then. A push therefore looks for the
newest head after creating its own, and reports a conflict if that is another one. A cleanup
likewise checks that the head it read is still the newest.

The names cost no extra writes. The mark is one small write per removed or merged machine, and the
check is one more listing per push that publishes something.

## Held-back sessions

Tantivy, the search library, deletes a record by marking it, which leaves
its text in the file. So a segment with something to hold back is not uploaded. The machine writes a
copy of it without those records and publishes that. The copy has new dictionaries too, so no word,
path or session id is left that only a held-back session contains. This also covers records that
are deleted but still in the file.

Each copy is written and uploaded once. It needs as much free disk space as the segment until the
upload is done, then it is deleted. What stays in `sync/filtered` is which records it contains, and
what each segment says about each session, so the next push reads only new segments. Records deleted
later are marked in the copy. Sessions that may be published after all go to a small second copy, so the
first stays as it is. A copy is written again only when a session in it has to be held back, when
the depot lacks it, or when the index itself has merged the segment.

Small files share blobs, so a blob in use can hold files that are not. Once anything that was
published has to be held back, that push reuses only blobs that are in use down to the last byte.
