# Sync

Sync lets machines search each other's history through a **depot**: a small server you host
yourself, in a container, on Cloudflare, or on Modal. It keeps everything in a directory or in an
S3 bucket. All of them run the same code and pass the same tests.

## Set up

Pick one host. Each needs a signing secret, which only you hold.

**Your own server**

```bash
memex sync serve --data ~/memex-depot --listen 100.64.0.1:4711
```

The secret is created in the data directory on first run. Put HTTPS in front of it, or listen on
a Tailscale address: clients refuse plain HTTP anywhere else.

**A container**, on any host that runs them:

```bash
export MEMEX_DEPOT_SECRET=$(openssl rand -hex 32)
docker run -d -p 4711:4711 -v memex-depot:/data -e MEMEX_DEPOT_SECRET \
  ghcr.io/nicosuave/memex-depot
```

It listens on `PORT` if the host sets that, and keeps everything in `/data`, so mount a disk there.
Hosts without permanent disks can use a bucket.

**An S3 bucket** can take the place of the directory, for the server and for the container:

```bash
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_REGION=us-east-1
export AWS_ENDPOINT_URL_S3=https://ACCOUNT.r2.cloudflarestorage.com   # unless it is Amazon's
export MEMEX_DEPOT_SECRET=...                                         # not kept in the bucket
memex sync serve --data s3://bucket/prefix --listen 100.64.0.1:4711
```

For the container, pass these with `-e`, and the location as `MEMEX_DEPOT_DATA`. The keys must be
allowed to read, write, list and delete. Only the server needs them, and several servers can share
a bucket.

The storage has to support writes that never replace an object (`If-None-Match: *`), or two
uploads at once could undo each other. Amazon S3, R2 and RustFS do. The server tries it when
it starts, and stops if the storage does not. It also has to be fast at small reads, because a
search makes hundreds: keep the server close to the bucket.

**Modal**

```bash
modal secret create memex-depot MEMEX_DEPOT_SECRET=$(openssl rand -hex 32)
modal deploy deploy/modal/memex_depot.py
```

**Cloudflare**

```bash
cd deploy/cloudflare
wrangler r2 bucket create memex-depot
openssl rand -hex 32 | wrangler secret put MEMEX_DEPOT_SECRET
wrangler deploy
```

Keep a copy of the secret: creating tokens needs it. Then make a token for each machine, with
`MEMEX_DEPOT_SECRET` set or `--data` pointing at the directory of your own server:

```bash
memex sync token --machine laptop --scope full
memex sync token --machine 'sandbox-*' --days 30
```

| Scope | Publishes its own machine | Reads other machines | Tags other machines' sessions |
| --- | --- | --- | --- |
| `push` (default) | yes | no | no |
| `read` | no | yes | no |
| `full` | yes | yes | yes |

Give your own machines `full` and sandboxes `push`. Code running in a sandbox can then add its own
history, but cannot read yours, retag it, or delete another machine's. A `full` token can also
remove other machines and merge their indexes, so keep it to machines you trust.

Configure each machine in `config.toml`, or with `MEMEX_SYNC_URL`, `MEMEX_SYNC_TOKEN` and
`MEMEX_SYNC_MACHINE`:

```toml
[redaction]
enabled = true

[sync]
url = "https://memex-depot.example.workers.dev"
token = "mxd1...."
machine = "laptop"   # default: the host name
```

If the index was created by Memex 0.41 or older, run `memex index compact --recompress` before you
add `[sync]`. It makes the index much smaller, but replaces its files, so running it later uploads
everything again. See [index storage](index-storage.md) for what to upgrade first.

The daemon then uploads every five minutes. `memex sync push` uploads right away.

### When to upload

Under `[sync]`, set any of these. Whichever comes first starts an upload:

```toml
flush_interval = "30m"     # at the latest after this long (default "5m")
flush_idle = "1m"          # once nothing new has been indexed for this long (default: off)
flush_size = "16MB"        # once the index has grown by this much (default: off)
flush_on_shutdown = true   # upload what is left when the daemon stops (default false)
```

A long `flush_interval` with a short `flush_idle` writes the least: one upload soon after a session
goes quiet instead of several while it runs. Until then, other machines do not see it, and it exists
only on this one.

Times are in `s`, `m`, `h` or `d` and at least `10s`; sizes are in `KB`, `MB` or `GB`. An upload
with nothing new writes nothing. After a failed upload, the daemon tries again in 30 seconds, then
less and less often, up to `flush_interval`. At shutdown it always tries once, so tags and projects
you just changed are included; if that takes longer than ten seconds it is abandoned and made at
the next start. With `auto = false`, only `memex sync push` uploads.

A sandbox usually has no daemon. Run `memex sync push` as its last step, or whenever you want its
history saved.

### Keep sessions on this machine

Under `[sync]`, name what must never be published, such as work history:

```toml
exclude = ["~/Code/acme-*", "acme-*"]
```

- A glob with a `/` matches a folder and everything below it, `~/` being the home directory. It is
  compared with where a session ran, its repository and its transcript, so `~/Code/acme-*` also
  covers the worktrees of those repositories, wherever they are. Symbolic links are followed.
- A glob without a `/` matches a project, or the name of any folder on the way.

Upper and lower case are the same. A session that is held back takes along the ones it was forked
from or started, and the ones forked from or started by it.

While anything is excluded, Memex also holds back sessions without a known directory, and records
whose session is not in the session list, because it cannot tell where those belong. An invalid glob
stops the push.

Older versions of Memex do not know this setting and ignore it, so update every Memex that
pushes from this machine, and restart its daemon, before you rely on it.

Look at the result before the first push. This uploads nothing, and needs no depot or token:

```bash
memex sync preview                   # how many sessions, and why the others are held back
memex sync preview --list held       # one JSON line for each session
memex sync preview --list published
```

A change takes effect at the next push, also for sessions that were published before. Searches on
other machines stop finding those at once. What was already uploaded stays in the depot until its
next cleanup, at this machine's first push after about an hour. What an upload that was cut off had
sent before you excluded something goes within the next sixteen pushes, or within a day if this
machine has a `full` token.

## Use

```bash
memex search "pool deadlock"                  # this machine and all synced ones
memex search "pool deadlock" --machine sync   # only synced machines
memex search "pool deadlock" --machine sync/sandbox-7
memex sessions --machine sync --tag release
memex usage --machine sync/old-laptop

memex sync push             # index new sessions and publish them now
memex sync status           # what each machine has published
memex sync remove old-laptop
```

Results name the machine they came from as `sync/<machine>`, and that name works wherever
Memex takes `--machine`. Searches, sessions, activity, usage, and filters by directory, tag and
project all work. If two machines have the same session, each copy keeps its own contents,
directory, project and usage. Reading such a session with `--machine sync` is refused with the
machines to choose from; results already name the right one. Semantic and hybrid searches cover
the machines that have embeddings.

Tag a synced session, or move it to another project, from any machine with a `full` token:

```bash
memex session tag add <session> release --machine sync
memex session set-project <session> website --machine sync/sandbox-7
```

You see the change at once: a moved session is searched, counted and shown under its new project
only. Other machines see it after this one's next push, and the session's
own machine also applies it to its local lists. If two machines change the same tag or project,
the later change wins, even if one was offline. Your machines all keep every change, so tags
survive the loss of the machine that made them, and a new machine gets them with its first push.

A synced machine's sessions can be continued on this one, even if that machine is gone:

```bash
memex transfer <session> --machine sync/sandbox-7 --to claude
```

This writes a new session from the published messages, in the same directory if it exists here
and otherwise in the current one. It is not a copy of the original transcript: secrets are
redacted, and tool activity is left out unless you pass `--mode strict`.

### What is published

- The search index: the text of messages and tool calls.
- The session list: titles, directories, times and message counts.
- Tags and projects you assigned.
- Token usage and cost, if `token_usage` is on: totals per hour, transcript and model, not single
  requests. The daemon updates them hourly, because measuring usage is much more work than
  publishing it.
- Embeddings, if you use them.

Push refuses to run while redaction is off, because an index can hold credentials that appeared
in sessions. `[sync] allow_unredacted = true` overrides that. Titles are redacted too, and a tag
or project name that looks like a credential is not published. Directory and file paths, and the
project names taken from them, are published as they are: filters need them. Enabling redaction cleans history
that Memex can parse again. Records whose original transcripts are gone keep their old text until
you remove them or rebuild the index.

## How it works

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

**Tags and projects** are the one thing you write yourself, so they work differently. Each change
is an edit: which session, which tag or project, what it became, and when. Removing a tag is an
edit too. For each tag and project the latest edit wins, so machines can merge edits in any order
and agree. A machine with a `full` token first takes over the other trusted machines' edits, then
publishes all it knows. The depot records which heads came from such a token. Edits from any other
machine count only for sessions that no other machine has, not even as the parent of one of its
own. The depot cannot tell which of two machines had a session first, so while both publish it,
neither can tag it without a `full` token. Which edits count depends only on what the depot holds:
not on what a reader saw before, or on which machine it asks for.

**Reading session lists.** A reader keeps the other machines' session lists and the edits that
count in one local database, and downloads only the pieces that changed. Sessions and edits are
replaced in one transaction, so processes that read at the same time always find a complete copy,
as one of them asked for it.

**Usage** is priced by the machine that measured it, before adding up, because some models charge
more for large requests. A newer price list on the reading machine does not change it.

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

**Searching by meaning** compares the query with every published embedding, so it needs all of
them: about 390 MB for a million embeddings of 384 dimensions. The first such search downloads
them, and later ones only what changed. Up to 512 MB are kept on disk. Embeddings beyond that are
downloaded for each search and never written, because swapping them in and out would wear out the
disk and save nothing. Filters are applied before comparing, so a filtered search finds the
nearest of all records that pass.

**Writes.** A small push is two objects: one blob and one head. Segments of 8 MiB or more get a
blob each. A push with nothing new writes nothing.

**Many small machines.** Hundreds of finished sandboxes would mean hundreds of tiny indexes to
open. When at least 16 machines have published nothing for an hour, a machine with a `full` token
merges them into one shared index as part of its next push. The depot then deletes the originals,
leaving a mark of a few bytes in place of each machine's next head. If a deletion fails, the next
merge or cleanup repeats it, and until then nothing is counted or merged twice.
Results keep their machine names, and a sandbox that comes back simply publishes again.
`memex sync fold` does the same on demand. Machines with more than 64 MiB are never merged.

**Commits.** A host provides four operations: create if absent, read, list, delete. Each machine
writes only its own heads, and a head is created only if that generation does not exist, so
machines never contend and no lock, lease, or database is needed. The depot refuses a head whose
blobs are incomplete.

Pushes of the same index take turns on that machine. A push reads the index only after it has seen
the head it is going to replace, and again if another push gets there first. So a slow push never
replaces a newer index with an older one.

**Cleanup.** A blob that a new head no longer uses is kept for an hour, so that searches already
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

**Held-back sessions.** Tantivy, the search library, deletes a record by marking it, which leaves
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

**Deleting history.** Deleted records disappear from searches at the next push. Their bytes
remain in the depot until this machine's index compacts that segment. `memex sync remove`
deletes everything at once, except for a merged machine: its records disappear at once, and their
bytes go with the next merge.

## Limits

- `exclude` goes by the directory Memex recorded for a session, which is one per transcript, and not
  by what was said. A session that quotes an excluded one, or moves on to an excluded project later,
  is published.
- If this machine's index was merged into the shared one before you excluded something, those bytes
  go with the next merge.
- Excluding a session later cannot recall what others have already read. Machines keep copies of
  session lists until they next ask the depot. Other trusted machines take over tags and project
  names, and keep publishing those they already have.
- Records keep their numbers, and the gaps show how many are held back.
- While anything is excluded, a tag you give to another machine's session is published only as long
  as that session is.
- Memories, dreams and SQL are not published. They still need the machine itself. `memex sql` and
  memory searches leave synced machines out, and refuse `--machine sync`.
- A tag or project change is by session ID, so it applies to every copy of that session.
- Changes that only a removed machine knew are gone. Push once more from another trusted machine
  before `memex sync remove`.
- If a machine's very last upload never finished, its parts stay until that machine pushes again or
  you run `memex sync remove`: the depot cannot tell them from an upload still under way.
- Time filters on synced usage are accurate to the hour.
- Semantic search needs the embedding model that the other machine used.
- Revoke a token by letting it expire or by changing the secret, which revokes all of them.
