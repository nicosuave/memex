------------------------ MODULE CheckpointMigration ------------------------
EXTENDS Naturals

\* lifecycle.rs: one ingest owner migrates or explicitly resets. Each
\* sidecar is an opaque document. Zero means absent. A newer legacy
\* write uses token 2 and stale sidecars after a SQL import use token 3.
CONSTANTS MaxCrashes, ProtectReset, RecheckLegacy, KeepImported
Pair(n) == [pending |-> n, cache |-> n]
Empty == Pair(0)
Rejected == Pair(9)
Marker(v, id) == [version |-> v, id |-> id]
Db(v, id, payload) == [version |-> v, id |-> id, payload |-> payload]
NoDb == Db(0, 0, Empty)
Missing == Marker("missing", 0)
Legacy == Marker("legacy", 0)
Tombstone == Marker("reset", 0)
V1 == Marker("v1", 1)
V2(id) == Marker("v2", id)

VARIABLES marker, db, receipt, synced, sidecars, archives,
          expected, phase, reset, crashes, reader, observed, badRead
disk == <<marker, db, receipt, synced, sidecars, archives>>
client == <<reader, observed, badRead>>
vars == <<disk, expected, phase, reset, crashes, client>>

\* Include mismatched identities, database version rollback, missing
\* database and an unexplained bootstrap. Their only recovery is reset.
Init ==
    /\ \E choice \in {
        <<Legacy, NoDb, Pair(1)>>,
        <<Missing, NoDb, Pair(1)>>,
        <<V1, Db(1, 1, Empty), Pair(1)>>,
        <<V2(1), Db(2, 2, Pair(2)), Rejected>>,
        <<V2(1), Db(1, 1, Empty), Rejected>>,
        <<V2(1), NoDb, Rejected>>,
        <<Missing, Db(2, 1, Pair(2)), Rejected>>} :
           /\ marker = choice[1] /\ db = choice[2] /\ expected = choice[3]
    /\ sidecars = Pair(1) /\ receipt = 0 /\ synced = FALSE /\ archives = {}
    /\ phase = "idle" /\ reset = "unused" /\ crashes = 0
    /\ reader = "idle" /\ observed = Missing /\ badRead = FALSE

\* open_reader, validate_bootstrap and open_active. A committed v2 WAL
\* import already owns both columns under a matching v1 marker.
Bootstrap == db.version = 0 \/ (receipt # 0 /\ receipt = db.id
                               /\ db.payload \in {Empty, sidecars})
Authority ==
    CASE marker = Tombstone -> Rejected
      [] marker = Legacy -> sidecars
      [] marker = Missing -> IF Bootstrap THEN sidecars ELSE Rejected
      [] OTHER -> IF marker.id # db.id THEN Rejected
                  ELSE IF db.version = 2 THEN db.payload
                  ELSE IF marker = V1 /\ db.version = 1 THEN sidecars
                  ELSE Rejected

\* Legacy JSON readers take no lifecycle lease. A migration or reset
\* between classification and sidecar access must invalidate that route.
\* SQL readers obtain a shared lease and re-read the marker before use.
Observe ==
    /\ reader = "idle"
    /\ observed' = marker
    /\ reader' = IF marker = Missing /\ Authority = Rejected THEN "closed"
                 ELSE IF marker \in {Legacy, Missing} THEN "sidecars" ELSE "opening"
    /\ UNCHANGED <<disk, expected, phase, reset, crashes, badRead>>

ReadLegacy ==
    /\ reader = "sidecars"
    /\ LET accept == ~RecheckLegacy \/ (observed = marker /\ Authority # Rejected)
       IN badRead' = (accept /\ sidecars # expected)
    /\ reader' = "closed"
    /\ UNCHANGED <<disk, expected, phase, reset, crashes, observed>>

OpenSql ==
    /\ reader = "opening" /\ phase = "idle"
    /\ reader' = IF marker = observed /\ Authority # Rejected THEN "leased" ELSE "closed"
    /\ UNCHANGED <<disk, expected, phase, reset, crashes, observed, badRead>>

CloseSql ==
    /\ reader = "leased"
    /\ reader' = "closed"
    /\ badRead' = (Authority # expected \/ marker # observed)
    /\ UNCHANGED <<disk, expected, phase, reset, crashes, observed>>

\* Only a finite number of sidecar changes. An interrupted direct legacy
\* import must follow the new files, whereas a committed v1 upgrade must
\* ignore any leftover sidecars, even if they change before activation.
EditLegacy ==
    /\ marker = Legacy /\ phase = "idle" /\ db.version = 2 /\ sidecars = Pair(1)
    /\ sidecars' = Pair(2) /\ expected' = Pair(2)
    /\ UNCHANGED <<marker, db, receipt, synced, archives, phase, reset, crashes, client>>

StaleSidecars ==
    /\ marker = V1 /\ phase = "idle" /\ db.version = 2 /\ sidecars = Pair(1)
    /\ sidecars' = Pair(3)
    /\ UNCHANGED <<marker, db, receipt, synced, archives, expected, phase, reset, crashes, client>>

Ready == marker.version = "v2" /\ sidecars = Empty /\ Authority # Rejected
BeginUpgrade ==
    /\ phase = "idle" /\ reader # "leased" /\ Authority # Rejected /\ ~Ready
    /\ phase' = CASE marker.version = "v2" -> "cleanPending"
                  [] marker = V1 /\ db.version = 2 /\ KeepImported -> "sync"
                  [] OTHER -> "archive"
    /\ UNCHANGED <<disk, expected, reset, crashes, client>>

Archive ==
    /\ phase = "archive"
    /\ archives' = archives \cup {sidecars}
    /\ receipt' = IF marker = Missing THEN (IF reset = "done" THEN 2 ELSE 1) ELSE receipt
    /\ phase' = "import"
    /\ UNCHANGED <<marker, db, synced, sidecars, expected, reset, crashes, client>>

\* One SQLite transaction changes the schema, identity and both columns.
Import ==
    /\ phase = "import"
    /\ db' = Db(2, IF marker = Missing THEN receipt ELSE 1, sidecars)
    /\ synced' = FALSE /\ phase' = "sync"
    /\ UNCHANGED <<marker, receipt, sidecars, archives, expected, reset, crashes, client>>

Sync ==
    /\ phase = "sync"
    /\ synced' = TRUE /\ phase' = "activate"
    /\ UNCHANGED <<marker, db, receipt, sidecars, archives, expected, reset, crashes, client>>

Activate ==
    /\ phase = "activate"
    /\ marker' = V2(db.id) /\ phase' = "cleanPending"
    /\ UNCHANGED <<db, receipt, synced, sidecars, archives, expected, reset, crashes, client>>

Cleanup ==
    /\ phase \in {"cleanPending", "cleanCache"}
    /\ sidecars' = IF phase = "cleanPending" THEN [sidecars EXCEPT !.pending = 0] ELSE Empty
    /\ phase' = IF phase = "cleanPending" THEN "cleanCache" ELSE "idle"
    /\ UNCHANGED <<marker, db, receipt, synced, archives, expected, reset, crashes, client>>

\* A durable reset marker must outlast every active artifact. Only an
\* explicit reset retries this sequence. The lifecycle lock inode and
\* immutable backups survive it. Bootstrap uses a fresh identity.
BeginReset ==
    /\ phase = "idle" /\ reader # "leased" /\ reset # "done"
    /\ marker' = IF ProtectReset THEN Tombstone ELSE Missing
    /\ reset' = "started" /\ expected' = Rejected /\ phase' = "dropDb"
    /\ UNCHANGED <<db, receipt, synced, sidecars, archives, crashes, client>>

DropDb ==
    /\ phase = "dropDb"
    /\ db' = NoDb /\ synced' = FALSE /\ phase' = "dropSides"
    /\ UNCHANGED <<marker, receipt, sidecars, archives, expected, reset, crashes, client>>

DropSides ==
    /\ phase = "dropSides"
    /\ sidecars' = Empty /\ phase' = "dropDerived"
    /\ UNCHANGED <<marker, db, receipt, synced, archives, expected, reset, crashes, client>>

\* Before reusing document IDs, remove the lexical index, vectors,
\* resumable backfill and analytics. An interrupted cleanup retries reset.
DropDerived ==
    /\ phase = "dropDerived" /\ phase' = "finishReset" /\ reset' = "clean"
    /\ UNCHANGED <<disk, expected, crashes, client>>

FinishReset ==
    /\ phase = "finishReset" /\ reset = "clean"
    /\ marker' = Missing /\ reset' = "done" /\ expected' = Empty /\ phase' = "idle"
    /\ UNCHANGED <<db, receipt, synced, sidecars, archives, crashes, client>>

\* A writer process crash releases exclusivity but leaves readers alive.
Crash ==
    /\ phase # "idle" /\ crashes < MaxCrashes
    /\ phase' = "idle" /\ crashes' = crashes + 1
    /\ UNCHANGED <<disk, expected, reset, client>>

Work ==
    \/ Observe \/ ReadLegacy \/ OpenSql \/ CloseSql
    \/ BeginUpgrade \/ Archive \/ Import \/ Sync \/ Activate \/ Cleanup
    \/ BeginReset \/ DropDb \/ DropSides \/ DropDerived \/ FinishReset
    \/ EditLegacy \/ StaleSidecars \/ Crash

\* Finite reader activity and bounded failures. A valid migration or an
\* explicitly started reset must eventually be retried; invalid roots
\* can remain rejected forever without requiring the user to reset.
Settled == phase = "idle" /\ (Ready \/ (expected = Rejected /\ reset = "unused"))
Next == Work \/ (Settled /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Work /\ ~Settled)

SoleAuthority == Authority = expected
ReaderConsistency == ~badRead /\ (reader = "leased" => phase = "idle" /\ marker = observed)
SafeActivation == marker.version = "v2" /\ expected # Rejected =>
                    synced /\ db.payload \in archives
PreserveArchives == [][archives \subseteq archives']_vars
Converges == <>[]Settled
=============================================================================
