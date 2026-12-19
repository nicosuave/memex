------------------------- MODULE IndexGenerations -------------------------
EXTENDS Naturals

\* run_index_compact has cloned base and released the ingest lease.
\* One append and one deletion can race it in either order. A generation
\* name is never reused. Each physical file is named "owner/component".
CONSTANTS ValidateInputs, RequireLease, PinBase, ReaderCount
Generations == {"base", "append", "delete", "merge"}
Readers == 1..ReaderCount
Base == {"base/a", "base/b", "base/k"}
Inputs == {"base/a", "base/b"}
Records == {"a", "a2", "b", "k", "k2"}

\* The two candidate input segments are represented by a and b. The
\* unrelated segment k stays live even when one of its records is deleted.
OriginalDocs(fs) ==
    (IF "base/a" \in fs THEN {"a", "a2"} ELSE {})
    \cup (IF "base/b" \in fs THEN {"b"} ELSE {})
    \cup (IF "base/k" \in fs THEN {"k", "k2"} ELSE {})

\* Masks belong to their original segment. They cannot hide a stale merged copy.
Visible(fs) ==
    ((OriginalDocs(fs) \ (IF "delete/a" \in fs THEN {"a"} ELSE {}))
                       \ (IF "delete/k" \in fs THEN {"k"} ELSE {}))
    \cup (IF "append/d" \in fs THEN {"d"} ELSE {})
    \cup (IF "merge/ab" \in fs THEN {"a", "a2", "b"} ELSE {})

VARIABLES refs, files, current, durable, committed, victim, waiting, writer, readers, pruning
vars == <<refs, files, current, durable, committed, victim, waiting, writer, readers, pruning>>

Idle == [status |-> "idle", gen |-> "none", snapshot |-> {}]
Closed == [Idle EXCEPT !.status = "closed"]
Init ==
    /\ refs = [g \in Generations |-> IF g \in {"base", "merge"} THEN Base ELSE {}]
    /\ files = Base
    /\ current = "base"
    /\ durable = "base"
    /\ committed = {}
    /\ victim \in {"a", "k"}
    /\ waiting = Generations \ {"base"}
    /\ writer = "none"
    /\ pruning = "none"
    /\ readers = [r \in Readers |-> Idle]

\* open_published reads CURRENT before acquiring a shared generation lease.
\* A reader losing the race to an exclusive prune retries its lookup.
Observe(r) ==
    /\ readers[r].status = "idle"
    /\ readers' = [readers EXCEPT ![r] =
          [status |-> "opening", gen |-> current, snapshot |-> Visible(refs[current])]]
    /\ UNCHANGED <<refs, files, current, durable, committed, victim, waiting, writer, pruning>>

Acquire(r) ==
    /\ readers[r].status = "opening"
    /\ LET g == readers[r].gen IN
           readers' = IF refs[g] = {} \/ (RequireLease /\ g = pruning)
                      THEN [readers EXCEPT ![r] = Idle]
                      ELSE [readers EXCEPT ![r].status = "leased"]
    /\ UNCHANGED <<refs, files, current, durable, committed, victim, waiting, writer, pruning>>

Release(r) ==
    /\ readers[r].status = "leased"
    /\ readers' = [readers EXCEPT ![r] = Closed]
    /\ UNCHANGED <<refs, files, current, durable, committed, victim, waiting, writer, pruning>>

\* rebase_compaction compares input metadata and physical owners. A changed
\* input here has a new deletion file. Remove its mask with the old segment
\* when replacing the inputs, so a stale merge would resurrect its record.
InputFiles == Inputs \cup {"delete/a"}
UnchangedInputs == refs["merge"] \cap InputFiles = refs[current] \cap InputFiles
NewFile(g) ==
    CASE g = "append" -> "append/d"
      [] g = "delete" -> IF victim = "a" THEN "delete/a" ELSE "delete/k"
      [] g = "merge"  -> "merge/ab"
Replacement(g) ==
    (IF g = "merge" THEN refs[current] \ InputFiles ELSE refs[current]) \cup {NewFile(g)}

\* Ingest lease serializes latest-generation validation through publication.
\* Stop admitting refreshes once the detached merge finishes its race.
Prepare(g) ==
    /\ writer = "none" /\ pruning = "none"
    /\ g \in waiting
    /\ waiting' = IF g = "merge" THEN {} ELSE waiting \ {g}
    /\ IF g = "merge" /\ ValidateInputs /\ ~UnchangedInputs
       THEN UNCHANGED <<refs, files, writer>>  \* stale merge, abandon staging
       ELSE /\ writer' = g
            /\ refs' = [refs EXCEPT ![g] = Replacement(g)]
            /\ files' = files \cup {NewFile(g)}
    /\ UNCHANGED <<current, durable, committed, victim, readers, pruning>>

\* A process exit before flipping CURRENT leaves the other actors alive.
Abort ==
    /\ writer # "none" /\ current # writer
    /\ writer' = "none"
    /\ UNCHANGED <<refs, files, current, durable, committed, victim, waiting, readers, pruning>>

\* The publication barrier orders payloads and manifest before CURRENT.
\* The root directory flush closes the interval in which a power loss
\* can recover the old pointer. The store guard excludes GC throughout.
Flip ==
    /\ writer # "none" /\ current # writer /\ current = durable
    /\ current' = writer
    /\ UNCHANGED <<refs, files, durable, committed, victim, waiting, writer, readers, pruning>>

\* A process can exit after replacement, including on a root sync error.
\* Readers survive. A new writer may prepare against this visible snapshot.
\* The previous pointer write drains no later than the next publication
\* barrier, and no cleanup is allowed until then.
ExitAfterFlip ==
    /\ current = writer
    /\ writer' = "none"
    /\ UNCHANGED <<refs, files, current, durable, committed, victim, waiting, readers, pruning>>

Flush ==
    /\ current # durable
    /\ durable' = current
    /\ committed' = committed \cup {current}
    /\ writer' = IF current = writer THEN "none" ELSE writer
    /\ UNCHANGED <<refs, files, current, victim, waiting, readers, pruning>>

\* A crash before the flip may leave a prepared directory or only its
\* adopted files. After the flip, either pointer can survive until Flush.
\* A reboot releases every lease. Reopened readers can use the surviving
\* pointer. Fresh writes after restart belong to another bounded run.
Crash ==
    /\ (writer # "none" \/ current # durable)
    /\ current' \in {current, durable}
    /\ durable' = current'
    /\ committed' = committed \cup {current'}
    /\ refs' \in IF writer \in {current, "none"} THEN {refs} ELSE {refs, [refs EXCEPT ![writer] = {}]}
    /\ readers' = [r \in Readers |-> Idle]
    /\ writer' = "none"
    /\ waiting' = {}
    /\ UNCHANGED <<files, victim, pruning>>

\* The compactor holds leases on both its base and its staging directory.
\* A shared segment can outlive the generation that originally created it.
Leased == {readers[r].gen : r \in {i \in Readers : readers[i].status = "leased"}}
Pinned == Leased \cup (IF "merge" \notin waiting THEN {}
                       ELSE IF PinBase THEN {"merge", "base"} ELSE {"merge"})
Retained == {g \in Generations : refs[g] # {}}
Reachable == UNION {refs[g] : g \in Generations}
\* remove_dir_all is not atomic. After the exclusive lock is acquired,
\* .lease can be unlinked while the rest of a shared index still opens.
\* That window must not be mistaken for a legacy, pre-lease generation.
StartPrune ==
    /\ writer = "none" /\ pruning = "none" /\ current = durable
    /\ pruning' \in Retained \ (Pinned \cup {current})
    /\ UNCHANGED <<refs, files, current, durable, committed, victim, waiting, writer, readers>>

FinishPrune ==
    /\ pruning # "none"
    /\ refs' = [refs EXCEPT ![pruning] = {}]
    /\ pruning' = "none"
    /\ UNCHANGED <<files, current, durable, committed, victim, waiting, writer, readers>>

Collect ==
    /\ writer = "none" /\ pruning = "none" /\ current = durable /\ files # Reachable
    /\ files' = files \cap Reachable
    /\ UNCHANGED <<refs, current, durable, committed, victim, waiting, writer, readers, pruning>>

Work ==
    \/ \E r \in Readers : Observe(r) \/ Acquire(r) \/ Release(r)
    \/ \E g \in Generations \ {"base"} : Prepare(g)
    \/ Flip \/ Flush \/ Abort \/ ExitAfterFlip \/ Crash
    \/ StartPrune \/ FinishPrune \/ Collect

\* Between genuine transitions there may be arbitrary delays. Each actor
\* has finite work, so weak fairness suffices if cleanup keeps running.
Done == waiting = {} /\ writer = "none" /\ \A r \in Readers : readers[r] = Closed
Next == Work \/ (Done /\ UNCHANGED vars)
Spec == Init /\ [][Next]_vars /\ WF_vars(Work)

\* The oracle depends on published edits only, never on the merged files.
Expected(history) ==
    (Records \cup (IF "append" \in history THEN {"d"} ELSE {}))
      \ (IF "delete" \in history THEN {victim} ELSE {})
LogicalContents ==
    /\ Visible(refs[current]) = Expected(committed \cup {current})
    /\ Visible(refs[durable]) = Expected(committed)
    \* A set of visible IDs alone cannot detect duplicate records.
    /\ "merge/ab" \in refs[current] => refs[current] \cap Inputs = {}
Readable ==
    /\ {current, durable} \cup Pinned \subseteq Retained
    /\ Reachable \subseteq files
    /\ ("merge" \in waiting => refs["base"] = Base /\ refs["merge"] = Base)
\* Check admission independently of the implementation's input comparison.
\* An abort or crash after admission may still prevent the merge publishing.
AdmitValidMerge ==
    [][ ("merge" \in waiting /\ "merge" \notin waiting' /\ writer = "none"
         /\ current' = current /\ durable' = durable
         /\ (victim # "a" \/ "delete" \notin committed \cup {current}))
         => writer' = "merge" ]_vars
Snapshots ==
    \A r \in Readers : readers[r].status = "leased" =>
        Visible(refs[readers[r].gen]) = readers[r].snapshot
Reclaimed == <>(Done /\ Retained = {current} /\ files = refs[current])
=============================================================================
