------------------------- MODULE VectorBackfill -------------------------
EXTENDS Naturals

\* A logical vector carries its immutable doc_id and its original embedding
\* identity. Changing just the width or just the model invalidates reuse.
CONSTANTS MaxCrashes, MaxChanges, RefreshSnapshot, ProtectFirstRun, CheckShape
Shapes == {<<"a", 2>>, <<"a", 3>>, <<"b", 2>>}
None == <<"", 0>>
Ids(rows) == {r[1] : r \in rows}
Encode(ids, shape) == {<<id, shape>> : id \in ids}
Keep(rows, ids) == {r \in rows : r[1] \in ids}

VARIABLES live, desired, changes, crashes, active, checkpoint, phase, snapshot, target
env == <<live, desired, changes, crashes>>
worker == <<phase, snapshot, target>>
vars == <<env, active, checkpoint, worker>>
Empty == [shape |-> None, rows |-> {}]
ResetWorker == phase' = "idle" /\ snapshot' = {} /\ target' = None

Init ==
    /\ live = {1, 2} /\ desired = <<"a", 2>>
    /\ changes = 0 /\ crashes = 0
    /\ active = Empty /\ checkpoint = Empty
    /\ phase = "idle" /\ snapshot = {} /\ target = None

\* Append-only ingest can commit while the worker holds the embedding
\* lease. A replacement or deletion also retires affected active vectors.
\* IngestRecovery checks the internal crash points of that transaction.
Append ==
    /\ 3 \notin live /\ live' = live \cup {3}
    /\ UNCHANGED <<desired, changes, crashes, active, checkpoint, worker>>

Held == phase \notin {"idle", "queued"}
Retire ==
    /\ 1 \in live /\ (~Held \/ (~ProtectFirstRun /\ active.shape = None))
    /\ \E replacement \in {{}, {4}} : live' = (live \ {1}) \cup replacement
    /\ active' = [active EXCEPT !.rows = Keep(@, live')]
    /\ UNCHANGED <<desired, changes, crashes, checkpoint, worker>>

\* The old worker can publish before the daemon sees a config change.
\* Stopping it instead is an interrupted run. Either way, recheck work.
Reconfigure ==
    /\ changes < MaxChanges /\ changes' = changes + 1
    /\ desired' \in Shapes \ {desired}
    /\ UNCHANGED <<live, crashes, active, checkpoint, worker>>

Matches(ids, shape) == active.shape = shape /\ Ids(active.rows) = ids
NeedsWork == checkpoint # Empty \/ ~Matches(live, desired)

\* service_embedding_worker can observe an older lexical generation.
\* Acquire must read CURRENT under the embedding lease, even on the
\* very first run. The config is the one used by the launched process.
Queue ==
    /\ phase = "idle" /\ NeedsWork
    /\ phase' = "queued" /\ snapshot' = live /\ target' = desired
    /\ UNCHANGED <<env, active, checkpoint>>

Acquire ==
    /\ phase = "queued"
    /\ snapshot' = IF RefreshSnapshot THEN live ELSE snapshot
    /\ phase' = IF Matches(snapshot', target) THEN "clear" ELSE "prepare"
    /\ UNCHANGED <<env, active, checkpoint, target>>

Compatible == IF active.shape = target THEN active.rows ELSE {}
Resume ==
    IF CheckShape /\ checkpoint.shape # target THEN {}
    ELSE Keep(checkpoint.rows, snapshot \ Ids(Compatible))

\* BackfillStore::prepare discards incompatible work before writing the
\* new identity. retain_pending also excludes deleted and already live IDs.
Prepare ==
    /\ phase = "prepare"
    /\ checkpoint' = [shape |-> target, rows |-> Resume]
    /\ phase' = "embedding"
    /\ UNCHANGED <<env, active, snapshot, target>>

\* One document per SQLite transaction maximizes interruption points.
Missing == snapshot \ (Ids(Compatible) \cup Ids(checkpoint.rows))
Batch ==
    /\ phase = "embedding"
    /\ \E id \in Missing :
           checkpoint' = [checkpoint EXCEPT !.rows = @ \cup Encode({id}, target)]
    /\ UNCHANGED <<env, active, worker>>

Finalize ==
    /\ phase = "embedding" /\ Missing = {}
    /\ phase' = "saving"
    /\ UNCHANGED <<env, active, checkpoint, snapshot, target>>

\* Combine compatible active rows and staged work. Publish a single
\* generation pointer, then separately remove the checkpoint database.
Save ==
    /\ phase = "saving"
    /\ active' = [shape |-> target, rows |-> Keep(Compatible \cup checkpoint.rows, snapshot)]
    /\ phase' = "clear"
    /\ UNCHANGED <<env, checkpoint, snapshot, target>>

Clear ==
    /\ phase = "clear"
    /\ checkpoint' = Empty /\ ResetWorker
    /\ UNCHANGED <<env, active>>

Interrupt ==
    /\ Held /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1 /\ ResetWorker
    /\ UNCHANGED <<live, desired, changes, active, checkpoint>>

Advance == Queue \/ Acquire \/ Prepare \/ Batch \/ Finalize \/ Save \/ Clear
Settled == phase = "idle" /\ ~NeedsWork
Next == Advance \/ Append \/ Retire \/ Reconfigure \/ Interrupt
        \/ (Settled /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance)

\* A snapshot may trail an append, but it cannot resurrect a retired ID.
LiveVectors == Ids(active.rows) \subseteq live
CompatibleVectors == active.rows = Encode(Ids(active.rows), active.shape)
CompleteOnSave == phase = "clear" => active = [shape |-> target, rows |-> Encode(snapshot, target)]

\* Losing reusable batches on restart would still allow eventual coverage.
\* Check their retention separately, along with publication atomicity.
DurableWork ==
    [][ /\ (crashes' # crashes => checkpoint' = checkpoint /\ active' = active)
        /\ (phase = "prepare" /\ phase' = "embedding" /\ checkpoint.shape = target
             => Keep(checkpoint.rows, snapshot) \subseteq checkpoint'.rows \cup Compatible)
        /\ (phase \in {"embedding", "saving"} => checkpoint.rows \subseteq checkpoint'.rows)
        /\ (phase # "saving" => active' = [active EXCEPT !.rows = Keep(@, live')])
        /\ (phase = "clear" /\ phase' = "idle" /\ crashes' = crashes => checkpoint' = Empty)
      ]_vars
Converges == <>[](phase = "idle" /\ active = [shape |-> desired, rows |-> Encode(live, desired)]
                  /\ checkpoint = Empty)
==========================================================================
