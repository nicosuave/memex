----------------------- MODULE DiscoveryConvergence -----------------------
EXTENDS Naturals, FiniteSets

\* Two drivers share the same observation and commit rules. Check each in
\* isolation so periodic daemon walks cannot mask a stalled journal reader.
CONSTANTS MaxEdits, MaxFailures, CaptureEarly, RetryDeferred
Paths == {"a", "b"}
\* A cold existing transcript grows. A second one is created, may fail
\* its first parse, and can later be removed. Zero denotes absence.
Disk(n) == [a |-> IF n < 1 THEN 1 ELSE IF n < 3 THEN 2 ELSE 3,
            b |-> IF n >= 2 /\ n < 4 THEN 1 ELSE 0]
Stamp(n) == IF n < 2 THEN 0 ELSE IF n < 4 THEN 1 ELSE 2
Changes(lo, hi) ==
    {p \in Paths : \E n \in (lo+1)..hi : Disk(n)[p] # Disk(n-1)[p]}

VARIABLES driver, epoch, root, queue, overflow, due, wait, failures,
          records, stamp, cursor, gap, retry, batch

watch == <<queue, overflow, due, wait, failures>>
checkpoint == <<records, stamp, cursor, retry>>
vars == <<driver, epoch, root, watch, checkpoint, gap, batch>>
Idle == [kind |-> "idle", at |-> 0, paths |-> {}, online |-> FALSE]
Daemon == driver = "watch"
Online == root # "absent"
Init ==
    /\ driver \in {"watch", "journal"}
    /\ epoch = 0 /\ root = "up"
    /\ queue = {} /\ overflow = FALSE /\ due = 2
    /\ wait = 0 /\ failures = 0
    /\ records = Disk(0) /\ stamp = 0 /\ cursor = 0 /\ gap = FALSE
    /\ retry = "fresh" /\ batch = Idle

\* An event can arrive after the scheduler has drained its queue. Watch
\* delivery can be silent (e.g. held-open file), targeted, or overflow.
\* A dropped journal interval instead makes replay unusable until a walk.
Edit ==
    /\ Online /\ epoch < MaxEdits
    /\ epoch' = epoch + 1
    /\ IF Daemon
       THEN /\ queue' \in {queue, queue \cup Changes(epoch, epoch')}
            /\ overflow' \in {overflow, TRUE}
            /\ UNCHANGED gap
       ELSE /\ gap' \in {gap, TRUE}
            /\ UNCHANGED <<queue, overflow>>
    /\ UNCHANGED <<driver, root, due, wait, failures, checkpoint, batch>>

\* An observation of an unavailable root is not evidence of deletion.
\* The availability change invalidates a replay or arms a watcher resync.
RootChange ==
    /\ (batch = Idle \/ ~Online) /\ root # "restored"
    /\ root' = IF Online THEN "absent" ELSE "restored"
    /\ overflow' = Daemon /\ gap' = ~Daemon
    /\ UNCHANGED <<driver, epoch, queue, due, wait, failures, checkpoint, batch>>

\* Collapse debounce and minimum spacing into scheduling eligibility.
\* Time advances independently of targeted work. A whole-refresh failure
\* retains the batch for retry, a file failure retains just its path.
Dec(n) == IF n = 0 THEN 0 ELSE n-1
Tick ==
    /\ due' = IF Daemon THEN Dec(due) ELSE due
    /\ wait' = Dec(wait)
    /\ retry' = IF retry = "waiting" THEN "due" ELSE retry
    /\ UNCHANGED <<driver, epoch, root, queue, overflow, failures,
                   records, stamp, cursor, gap, batch>>

\* StampedWalk can reuse names only with the same directory stamp.
\* It still stats known files, including failed files with no row yet.
Known == {p \in Paths : records[p] # 0} \cup
         (IF retry \in {"waiting","due"} THEN {"b"} ELSE {})
Walk == IF ~Online THEN {} ELSE IF stamp = Stamp(epoch) THEN Known ELSE Paths
JournalHints == Changes(cursor,epoch) \cup
                (IF RetryDeferred /\ retry = "due" THEN {"b"} ELSE {})
Full == IF Daemon THEN overflow \/ due = 0 ELSE gap

\* Capture the interval before reading files. Arrivals during a refresh
\* remain in the queue, separate from the batch being acknowledged.
Start ==
    /\ batch = Idle /\ wait = 0
    /\ IF Daemon THEN Full \/ queue # {} ELSE Online
    /\ batch' = [kind |-> IF Full THEN "walk" ELSE IF Daemon THEN "dirty" ELSE "replay",
                  at |-> epoch, online |-> Online,
                  paths |-> IF Full THEN Walk ELSE IF Daemon THEN queue ELSE JournalHints]
    /\ queue' = {} /\ overflow' = FALSE /\ gap' = FALSE
    /\ UNCHANGED <<driver, epoch, root, due, wait, failures, checkpoint>>

Fail ==
    /\ batch # Idle /\ failures < MaxFailures
    /\ failures' = failures + 1 /\ wait' = 2^failures
    /\ queue' = IF Daemon THEN queue \cup batch.paths ELSE queue
    /\ overflow' = (overflow \/ (Daemon /\ batch.kind = "walk"))
    /\ gap' = (gap \/ (~Daemon /\ batch.kind = "walk"))
    /\ batch' = Idle
    /\ UNCHANGED <<driver, epoch, root, due, checkpoint>>

\* A failed first parse cancels publication. The successful isolation
\* retry covers the same selection and commits its cursor with b deferred.
Commit(defer) ==
    /\ batch # Idle
    /\ LET seen == Disk(batch.at)
           touched == "b" \in batch.paths
           skip == defer \/ (retry = "waiting" /\ seen.b # 0)
       IN /\ defer => (touched /\ seen.b # 0 /\ retry = "fresh")
          /\ records' = [p \in Paths |->
                IF p \in batch.paths /\ ~(p = "b" /\ skip) THEN seen[p] ELSE records[p]]
          /\ retry' = IF defer THEN "waiting"
                      ELSE IF touched /\ ~skip /\ retry # "fresh" THEN "done" ELSE retry
    \* A remount after enumeration cannot certify the missed directory.
    /\ stamp' = IF batch.kind = "walk" /\ batch.online THEN Stamp(batch.at) ELSE stamp
    /\ cursor' = IF Daemon THEN cursor ELSE IF CaptureEarly THEN batch.at ELSE epoch
    /\ due' = IF Daemon /\ batch.kind = "walk" THEN 2 ELSE due
    /\ batch' = Idle
    /\ UNCHANGED <<driver, epoch, root, queue, overflow, wait, failures, gap>>

Finish == Fail \/ Commit(FALSE) \/ Commit(TRUE)
Next == Edit \/ RootChange \/ Tick \/ Start \/ Finish
Restore == ~Online /\ RootChange
\* A root can return between enumeration and settlement.
Spec == Init /\ [][Next]_vars /\ WF_vars(Restore)
        /\ WF_vars(Tick) /\ WF_vars(Start) /\ WF_vars(Finish)

\* The journal may certify a deferred file only while the retry obligation
\* survives. Events above the persisted cursor need not be visible yet.
JournalCovered ==
    Daemon \/ (records.a = Disk(cursor).a /\
               (records.b = Disk(cursor).b \/ retry \in {"waiting","due"}))
StampCovered == stamp # 1 \/ records.b # 0 \/ "b" \in Known \/ epoch >= 4
PreserveHints ==
    [][ /\ (batch # Idle => queue \subseteq queue' /\ (overflow => overflow'))
        /\ (~Online => records' = records)
        /\ (batch.kind = "dirty" => due' <= due)
        /\ (wait > 0 => batch' = Idle)
        /\ (failures' > failures => records' = records /\ stamp' = stamp /\ cursor' = cursor)
      ]_vars
Converges == <>[](records = Disk(epoch) /\ retry \notin {"waiting","due"})
=============================================================================
