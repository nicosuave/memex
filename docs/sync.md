# Sync

Sync lets your machines search each other's history, even while the others are off or gone. Each
machine uploads its search index to a **depot** that you host. A search reads just the parts it
needs from there.

The depot only stores files and checks access. It runs no searches, and there is no account or
service behind it other than the host you choose. How it works inside is in
[sync internals](sync-internals.md).

If your machines are on and reachable over SSH, you can search them
[without a depot](machines.md). You can use both at once.

## Set up

### 1. Choose where the depot runs

| Host | Choose it if |
| --- | --- |
| [Cloudflare](#cloudflare) | You have no server. Nothing runs while nobody uses it, and searches are fast. |
| [Your own server](#your-own-server) | You have a machine that is always on, reachable over Tailscale or HTTPS. |
| [A container](#a-container) | You use a host that runs containers. It needs a permanent disk or an S3 bucket. |
| [Modal](#modal) | You only want to save history from sandboxes there. Its storage is slow to search: with 9.6 GB of history, searches took 7 to 40 seconds, and 1 to 2 on Cloudflare. |

All of them behave the same, and you can [move later](#move-to-another-host).

### 2. Create the signing key

The depot trusts tokens that were signed with this key:

```bash
export MEMEX_DEPOT_SECRET=$(openssl rand -hex 32)
echo "$MEMEX_DEPOT_SECRET"
```

**Save it in your password manager now.** Hosts do not show it again, and you need it for every
token you create. Anyone who has it can read and delete everything in the depot.

### 3. Start the depot

Run these in the same terminal, so that the key is set. For Cloudflare and Modal, start in a
checkout of the [Memex repository](https://github.com/nicosuave/memex).

#### Cloudflare

You need [Wrangler](https://developers.cloudflare.com/workers/wrangler/) and Rust with
`rustup target add wasm32-unknown-unknown`. The first deploy also installs `worker-build`.

```bash
cd deploy/cloudflare
wrangler r2 bucket create memex-depot
wrangler deploy
printf %s "$MEMEX_DEPOT_SECRET" | wrangler secret put MEMEX_DEPOT_SECRET
```

`wrangler deploy` prints the address. A new one can take a minute until it always answers.

#### Your own server

```bash
memex sync serve --data ~/memex-depot --listen 100.64.0.1:4711
```

Listen on the machine's Tailscale address, as here, or put HTTPS in front: Memex refuses plain HTTP
anywhere else. Let a service manager keep it running, with `MEMEX_DEPOT_SECRET` set. Without the
variable, the server creates a key of its own in `~/memex-depot/secret`.

#### A container

```bash
docker run -d --restart unless-stopped -p 4711:4711 -v memex-depot:/data \
  -e MEMEX_DEPOT_SECRET ghcr.io/nicosuave/memex-depot
```

It serves plain HTTP on port 4711, or on `PORT` if the host sets that, so the host has to add HTTPS.
Everything is in `/data`: **without a permanent disk there, it is lost when the container is
replaced.** If the host has none, use a bucket.

#### An S3 bucket instead of a disk

The server and the container can keep everything in a bucket:

```bash
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_REGION=us-east-1
export AWS_ENDPOINT_URL_S3=https://ACCOUNT.r2.cloudflarestorage.com   # leave out for Amazon S3
memex sync serve --data s3://bucket/prefix --listen 100.64.0.1:4711
```

For the container, pass the same variables with `-e`, and the location as
`-e MEMEX_DEPOT_DATA=s3://bucket/prefix`. The keys must be allowed to read, write, list and delete.
Only the server needs them.

- The storage must be able to refuse to replace an object (`If-None-Match: *`), or two uploads at
  once could undo each other. Amazon S3, R2 and RustFS can. The server tries it when it starts, and
  stops if the storage cannot.
- A search makes hundreds of small reads, so run the server close to the bucket.

#### Modal

```bash
modal secret create memex-depot MEMEX_DEPOT_SECRET="$MEMEX_DEPOT_SECRET"
modal deploy deploy/modal/memex_depot.py
```

### 4. Create a token for each machine

```bash
memex sync token --machine laptop --scope full
memex sync token --machine 'sandbox-*' --days 30
```

This happens on your machine and needs `MEMEX_DEPOT_SECRET`, or `--data` with the directory of your
own server if that created the key.

| Scope | Publishes its own machine | Reads other machines | Tags other machines' sessions |
| --- | --- | --- | --- |
| `push` (default) | yes | no | no |
| `read` | no | yes | no |
| `full` | yes | yes | yes |

Give your own machines `full` and sandboxes `push`. Code running in a sandbox can then add its own
history, but cannot read yours, retag it, or delete another machine's. A `full` token can also
remove other machines and merge their indexes, so keep it to machines you trust.

### 5. Connect a machine

If its index was created by Memex 0.41 or older, first run `memex index compact --recompress`. That
makes the index much smaller but replaces its files, so doing it later uploads everything again. See
[index storage](index-storage.md) for what to upgrade before that.

Then add this to `~/.memex/config.toml`:

```toml
[redaction]
enabled = true

[sync]
url = "https://memex-depot.example.workers.dev"
token = "mxd1...."
machine = "laptop"   # the name in the token; default: the host name
```

A sandbox can do with [environment variables](#sandboxes) instead.

To leave some sessions out, set that up [before the first upload](#keep-sessions-on-this-machine).
Now upload, and see what the depot has:

```bash
memex sync push
memex sync status
```

The first upload sends the whole index and can take a while. From then on, the
[daemon](daemon.md) uploads what is new every five minutes. A machine without the daemon uploads
only when you run `memex sync push`.

Repeat steps 4 and 5 on the next machine, then search from there:

```bash
memex search "pool deadlock" --machine sync
```

## Use

```bash
memex search "pool deadlock"                  # this machine and all synced ones
memex search "pool deadlock" --machine sync   # everything in the depot
memex search "pool deadlock" --machine sync/sandbox-7
memex sessions --machine sync --tag release
memex usage --machine sync/old-laptop

memex sync push             # index new sessions and publish them now
memex sync status           # what each machine has published
memex sync remove old-laptop
```

`sync` stands for everything in the depot, including what this machine published. Where local history
is searched as well, as by default, that is left out, so nothing appears twice. `sync/*` always
leaves it out.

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

## What is published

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

## When to upload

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

With `flush_on_shutdown`, the daemon first indexes what was said since it last looked, for up to five
of those ten seconds.

## Sandboxes

Set `MEMEX_SYNC_URL`, `MEMEX_SYNC_TOKEN` and `MEMEX_SYNC_MACHINE` for everything that runs Memex
there. Redaction is then on unless the settings say otherwise. Give each sandbox a name of its own
and a token that can only `push`.

Run `memex sync push` as the last step. It indexes and uploads everything, and needs no daemon.

A sandbox that can end without warning loses what it has not uploaded by then. To keep that short,
run `memex daemon run` in it too, with these settings:

```toml
[sync]
flush_idle = "10s"         # soon after each turn
flush_interval = "30s"     # and during long ones
flush_on_shutdown = true   # when it is asked to stop
```

## Keep sessions on this machine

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

Older versions of Memex do not know `exclude` and ignore it, so update every Memex that
pushes from this machine, and restart its daemon, before you rely on it.

Some agents, such as Antigravity, do not always record a directory. To publish those sessions as well:

```toml
allow_unknown_folders = true
```

They are still held back if their transcript, project or a related session is excluded. Otherwise
Memex cannot tell whether one was about excluded work, so look at
`memex sync preview --list held` first.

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

## Look after it

### Move to another host

Set up the new depot, then change `url` and `token` on each machine. Its next upload sends the whole
index there. With `exclude`, that also takes free disk space for
[a copy of what it affects](sync-internals.md#held-back-sessions). History of machines that no longer
exist does not move along. The old depot stays as it is until you delete it.

### Revoke a token

A token works until it expires. To end one sooner, change the depot's `MEMEX_DEPOT_SECRET`. That
ends all of them, so every machine needs a new one.

### Remove a machine or old history

`memex sync remove old-laptop` deletes everything that machine published. If it was merged with other
[small machines](sync-internals.md#many-small-machines), its records disappear at once, and their
bytes go with the next merge.

Records that you delete on a machine disappear from searches at its next upload. Their bytes remain
in the depot until that machine's index compacts the segment they were in.

### Disk space on a machine that searches

What a search downloads is kept in `~/.memex/sync/cache`, up to 512 MB, so that later searches need
less. Reading sessions and searching by meaning keep more: up to another 512 MB of embeddings, and
the index columns they read. You can delete the directory at any time.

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
