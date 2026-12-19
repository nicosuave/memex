-------------------------- MODULE IngestRecovery --------------------------
EXTENDS Naturals, FiniteSets

\* One transcript and one independently deferrable OpenCode session.
\* A key is the logical identity of a message, id is its physical doc_id.
\* f: original -> append -> replacement or removal. d: original -> edit or removal.
CONSTANTS MaxCrashes, CleanReplay, ResumeDeletion
Sources == {"f", "d"}
Keys(v) == CASE v = 0 -> {"a"} [] v = 1 -> {"a", "b"}
             [] v = 2 -> {"c"} [] v = 3 -> {}
Messages(s, v) == IF s = "f" THEN Keys(v)
                  ELSE CASE v = 0 -> {"x"} [] v = 1 -> {"y"} [] v = 2 -> {}
Doc(s, k, n) == [src |-> s, key |-> k, id |-> n]
Initial == {Doc("f", "a", 1), Doc("d", "x", 2)}
At(rows, s) == {r \in rows : r.src = s}
Without(rows, scopes) == {r \in rows : r.src \notin scopes}
Ids(rows) == {r.id : r \in rows}

VARIABLES source, outage, crashes, embed,
          checkpoint, nextId, pending, reserved, vectorIntent, cleanIntent, embedIntent,
          catalog, lexical, vectors, phase, plan

env == <<source, outage, crashes, embed>>
state == <<checkpoint, nextId, pending, reserved, vectorIntent, cleanIntent, embedIntent>>
stores == <<catalog, lexical, vectors>>
vars == <<env, state, stores, phase, plan>>
EmptyPlan == [seen |-> [s \in Sources |-> 0], active |-> {}, remove |-> {},
              add |-> {}, clean |-> {}, reconcile |-> FALSE, recovery |-> FALSE]

Init ==
    /\ source = [s \in Sources |-> 0]
    /\ outage = 0 /\ crashes = 0 /\ embed \in BOOLEAN
    /\ checkpoint = source /\ nextId = 3
    /\ pending = {} /\ reserved = 3 /\ vectorIntent = FALSE
    /\ cleanIntent = {} /\ embedIntent = FALSE
    /\ catalog = Initial /\ lexical = Initial /\ vectors = Initial
    /\ phase = "idle" /\ plan = EmptyPlan

\* Changes can race any publication step, even a retry. An inaccessible
\* database must keep its old rows and any unfulfilled replay obligation.
Change ==
    /\ \/ /\ source.f = 0 /\ source' = [source EXCEPT !.f = 1]
       \/ /\ source.f = 1 /\ \E v \in {2, 3} : source' = [source EXCEPT !.f = v]
       \/ /\ source.d = 0 /\ \E v \in {1, 2} : source' = [source EXCEPT !.d = v]
    /\ UNCHANGED <<outage, crashes, embed, state, stores, phase, plan>>

Availability ==
    /\ outage < 2 /\ outage' = outage + 1
    /\ UNCHANGED <<source, crashes, embed, state, stores, phase, plan>>

Active == {s \in Sources : (s \in pending \/ checkpoint[s] # source[s])
                          /\ (s = "f" \/ outage # 1)}
\* prepare_pending_ingest_recovery hides the previous file checkpoint.
\* Only an uninterrupted append can reuse the previously indexed prefix.
Append == "f" \in Active /\ "f" \notin pending /\ source.f = 1
Replace == IF Append THEN Active \ {"f"} ELSE Active
FileKeys == IF "f" \notin Active THEN {} ELSE IF Append THEN {"b"} ELSE Keys(source.f)
FirstId == IF pending # {} THEN reserved ELSE nextId
NewFile == {Doc("f", k, FirstId + (IF k = "b" /\ ~Append THEN 1 ELSE 0)) : k \in FileKeys}
NewSession == IF "d" \in Active /\ source.d = 1
              THEN {Doc("d", "y", FirstId + Cardinality(FileKeys))} ELSE {}
NewRows == NewFile \cup NewSession

\* The old marker omitted vector deletion targets for lexical-only appends.
\* CleanReplay makes the replay's vector removal follow its lexical removal.
VectorDeletes == IF CleanReplay \/ "f" \notin pending \/ vectorIntent
                 THEN Replace ELSE Replace \ {"f"}
Reconcile == vectorIntent \/ (CleanReplay /\ "f" \in pending)
\* A mixed publication can include both a cleanup and a surviving
\* appended file. Its replay needs to restore coverage under fresh IDs.
EmbedNow == embed \/ embedIntent
            \/ (vectorIntent /\ "f" \in pending \ cleanIntent /\ source.f # 3)

\* A progress-only file keeps a checkpoint but contributes no rows.
\* recover_checkpoint normally refuses an unexplained empty index with
\* live vectors. Here CURRENT exists and all changes go through Intent.
CanOpen == lexical # {} \/ vectors = {}
           \/ (ResumeDeletion /\ vectorIntent /\ (cleanIntent # {} \/ "d" \in pending))

\* Modeled record changes require a durable intent. Canceled parses and
\* readiness metadata writes before this transaction are stuttering steps.
Intent ==
    /\ phase = "idle" /\ CanOpen /\ (Active # {} \/ vectorIntent)
    /\ plan' = [seen |-> source, active |-> Active, remove |-> Replace,
                add |-> NewRows, clean |-> VectorDeletes, reconcile |-> Reconcile,
                recovery |-> pending # {}]
    /\ pending' = pending \cup Active
    /\ reserved' = FirstId + Cardinality(NewRows)
    /\ cleanIntent' = VectorDeletes
    /\ embedIntent' = EmbedNow
    /\ vectorIntent' = (EmbedNow \/ Reconcile \/ VectorDeletes # {})
    /\ phase' = "analytics"
    /\ UNCHANGED <<env, checkpoint, nextId, stores>>

Apply(rows) == Without(rows, plan.remove) \cup plan.add

Analytics ==
    /\ phase = "analytics" /\ catalog' = Apply(catalog)
    /\ phase' = "lexical"
    /\ UNCHANGED <<env, state, lexical, vectors, plan>>

PublishLexical ==
    /\ phase = "lexical" /\ lexical' = Apply(lexical)
    /\ phase' = "vectors"
    /\ UNCHANGED <<env, state, catalog, vectors, plan>>

Staged == Without(vectors, plan.clean)
Retained == IF plan.reconcile THEN {r \in Staged : r.id \in Ids(lexical)} ELSE Staged
Missing == {r \in lexical : r.id \notin Ids(Retained)}
PublishVectors ==
    /\ phase = "vectors"
    /\ vectors' = IF embedIntent THEN Retained \cup Missing ELSE Retained
    /\ phase' = "complete"
    /\ UNCHANGED <<env, state, catalog, lexical, plan>>

\* Recovery backfills analytics from the published lexical snapshot.
Complete ==
    /\ phase = "complete"
    /\ catalog' = IF plan.recovery THEN lexical ELSE catalog
    /\ phase' = "checkpoint"
    /\ UNCHANGED <<env, state, lexical, vectors, plan>>

CommitDelta ==
    /\ phase = "checkpoint"
    /\ checkpoint' = [s \in Sources |-> IF s \in plan.active THEN plan.seen[s]
                                       ELSE checkpoint[s]]
    /\ nextId' = reserved /\ pending' = pending \ plan.active
    /\ vectorIntent' = FALSE
    /\ cleanIntent' = {} /\ embedIntent' = FALSE
    /\ phase' = "idle" /\ plan' = EmptyPlan
    /\ UNCHANGED <<env, reserved, stores>>

Crash ==
    /\ phase # "idle" /\ crashes < MaxCrashes
    /\ crashes' = crashes + 1 /\ phase' = "idle" /\ plan' = EmptyPlan
    /\ UNCHANGED <<source, outage, embed, state, stores>>

Advance == Intent \/ Analytics \/ PublishLexical \/ PublishVectors \/ Complete \/ CommitDelta
Next == Change \/ Availability \/ Advance \/ Crash \/ (phase = "idle" /\ UNCHANGED vars)
Restore == outage = 1 /\ Availability
Spec == Init /\ [][Next]_vars /\ WF_vars(Advance) /\ WF_vars(Restore)

\* The high-water mark covers every exposed ID, even between publications.
AllocatorSafe ==
    LET rows == catalog \cup lexical \cup vectors
    IN /\ Cardinality(Ids(rows)) = Cardinality(rows)
       /\ \A r \in rows : r.id < reserved
       /\ nextId <= reserved
       /\ (pending = {} => nextId = reserved)

CheckpointCovered ==
    \A s \in Sources \ pending :
        LET rows == At(lexical, s)
        IN /\ {r.key : r \in rows} = Messages(s, checkpoint[s])
           /\ Cardinality(rows) = Cardinality(Messages(s, checkpoint[s]))
           /\ At(catalog, s) = rows

VectorsLive == ~vectorIntent => vectors \subseteq lexical

\* Even while an intent permits cross-store skew, a published snapshot
\* must never contain two copies of a message.
UniqueMessages ==
    \A rows \in {catalog, lexical} :
        Cardinality({<<r.src, r.key>> : r \in rows}) = Cardinality(rows)

\* Only finalization can discharge work, and only for scopes actually
\* replayed. A deferred session must retain its exact published rows.
PreserveRecovery ==
    [][ /\ pending \ (IF phase = "checkpoint" THEN plan.active ELSE {}) \subseteq pending'
        /\ ("d" \notin plan.active => At(lexical', "d") = At(lexical, "d")
                                     /\ checkpoint'.d = checkpoint.d)
        /\ (phase = "idle" /\ phase' = "analytics" =>
              \A r \in plan'.add : r.id >= reserved)
        /\ vectors \cap lexical' \subseteq vectors'
        /\ (phase = "vectors" /\ phase' = "complete" /\ embedIntent => vectors' = lexical)
        /\ reserved' >= reserved ]_vars

Converges == <>[](phase = "idle" /\ pending = {} /\ checkpoint = source
                  /\ catalog = lexical /\ (embed => vectors = lexical))
=============================================================================
