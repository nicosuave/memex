------------------------ MODULE CompactionProgress ------------------------
EXTENDS Naturals

\* A bounded population of eligible small segments. Protected large segments
\* are constant, and the workload always has at least one mergeable byte tier
\* at the trigger. A successful merge replaces k inputs with one output.
\* In the deep check Trigger=9 and MinPeers=4 match needs_compaction.
CONSTANTS Trigger, MinPeers, Limit, MaxFaults, RememberDebt, RecheckLatest
ASSUME /\ 2 <= MinPeers /\ MinPeers <= Trigger /\ Trigger < Limit
       /\ MaxFaults \in Nat

VARIABLES segments, writing, blocked, busy, due, pending, launching,
          owner, inputs, stale, faults, epoch
worker == <<owner, inputs, stale>>
vars == <<segments, writing, blocked, busy, due, pending, launching,
          worker, faults, epoch>>

Eligible == segments >= Trigger
Init ==
    /\ segments = Trigger - 1
    /\ writing = TRUE /\ blocked = FALSE
    /\ busy = FALSE /\ due = FALSE /\ pending = FALSE /\ launching = 0
    /\ owner = "none" /\ inputs = 0 /\ stale = FALSE
    /\ faults = 0 /\ epoch = FALSE

\* Unbounded appends, or an arbitrary final append followed by no-op refreshes.
\* A refused append still needs a retry even if new writes stop.
StopWrites ==
    /\ writing /\ writing' = FALSE
    /\ UNCHANGED <<segments, blocked, busy, due, pending, launching, worker, faults, epoch>>

BeginRefresh ==
    /\ ~busy /\ busy' = TRUE
    /\ UNCHANGED <<segments, writing, blocked, due, pending, launching, worker, faults, epoch>>

\* Above the safety ceiling, check_continuous_segment_limit refuses to
\* publish. Even a failed refresh gives the scheduler another opportunity.
FinishRefresh ==
    /\ busy /\ busy' = FALSE
    /\ LET append == writing \/ blocked
           accepted == append /\ segments < Limit
       IN /\ segments' = IF accepted THEN segments + 1 ELSE segments
          /\ blocked' = (append /\ ~accepted)
          /\ pending' = (pending \/ (RememberDebt /\ accepted /\ segments' >= Trigger))
          /\ due' = (due \/ pending' \/ (append /\ segments' >= Trigger))
    /\ UNCHANGED <<writing, launching, worker, faults, epoch>>

\* A process exit after committing the checkpoint loses the call to the
\* scheduler. Publication must already have recorded the durable marker.
LoseProbe ==
    /\ due /\ faults < MaxFaults
    /\ due' = FALSE /\ faults' = faults + 1
    /\ UNCHANGED <<segments, writing, blocked, busy, pending, launching, worker, epoch>>

\* A deletion in an input invalidates the merge without retiring that
\* entire segment. Faults bound such edits plus spawn and worker failures.
Invalidate ==
    /\ busy /\ inputs > 0 /\ ~stale /\ faults < MaxFaults
    /\ stale' = TRUE /\ faults' = faults + 1
    /\ UNCHANGED <<segments, writing, blocked, busy, due, pending,
                   launching, owner, inputs, epoch>>

\* schedule_compaction_if_fragmented runs after releasing the ingest
\* lease. A different refresh may hold it by the time the scheduler probes.
\* Coalesce outstanding checks. Two schedulers can both pass the lock
\* probes before the first detached child starts.
Probe ==
    /\ due /\ launching < 2
    /\ due' = FALSE
    /\ pending' = (pending \/ Eligible)
    /\ launching' = IF ~busy /\ owner = "none" /\ (pending \/ Eligible)
                    THEN launching + 1 ELSE launching
    /\ UNCHANGED <<segments, writing, blocked, busy, worker, faults, epoch>>

SpawnFailure ==
    /\ launching > 0 /\ faults < MaxFaults
    /\ launching' = launching - 1 /\ faults' = faults + 1
    /\ UNCHANGED <<segments, writing, blocked, busy, due, pending, worker, epoch>>

\* A duplicate child exits when CompactionLock::try_acquire fails.
Spawn ==
    /\ launching > 0 /\ launching' = launching - 1
    /\ owner' = IF owner = "none" THEN "staging" ELSE owner
    /\ UNCHANGED <<segments, writing, blocked, busy, due, pending,
                   inputs, stale, faults, epoch>>

\* A timeout acquiring the ingest lease, an interrupted merge, or a child
\* exit before publication releases the compaction lock.
WorkerFailure ==
    /\ owner # "none" /\ faults < MaxFaults
    /\ owner' = "none" /\ inputs' = 0 /\ stale' = FALSE /\ faults' = faults + 1
    /\ UNCHANGED <<segments, writing, blocked, busy, due, pending, launching, epoch>>

\* Under the ingest lease select one tier. An obsolete request can still
\* find a smaller tier or no work. Merging itself runs without that lease.
Stage ==
    /\ owner = "staging" /\ ~busy
    /\ inputs' \in IF Eligible THEN MinPeers..segments ELSE {0} \cup (2..segments)
    /\ owner' = IF inputs' = 0 THEN "ready" ELSE "merging"
    /\ UNCHANGED <<segments, writing, blocked, busy, due, pending, launching,
                   stale, faults, epoch>>

Merge ==
    /\ owner = "merging" /\ owner' = "ready"
    /\ UNCHANGED <<segments, writing, blocked, busy, due, pending, launching,
                   inputs, stale, faults, epoch>>

\* run_index_compact rechecks the latest generation while holding the
\* ingest lease, including after a no-op. An invalidated merge is retried.
Publish ==
    /\ owner = "ready" /\ ~busy
    /\ LET success == ~stale /\ inputs > 0
       IN /\ segments' = IF success THEN segments - inputs + 1 ELSE segments
          /\ epoch' = IF success THEN ~epoch ELSE epoch
    /\ pending' = (stale \/ (RecheckLatest /\ segments' >= Trigger))
    /\ owner' = "none" /\ inputs' = 0 /\ stale' = FALSE
    /\ UNCHANGED <<writing, blocked, busy, due, launching, faults>>

Next == StopWrites \/ BeginRefresh \/ FinishRefresh \/ Invalidate
        \/ LoseProbe \/ Probe \/ SpawnFailure \/ Spawn \/ WorkerFailure \/ Stage \/ Merge \/ Publish

\* Keep receiving refresh attempts. A repeatedly available ingest lease
\* eventually admits a scheduler probe, a staging operation and a publish.
\* No assumption says appends must stop, or a merge must succeed.
Spec == Init /\ [][Next]_vars
        /\ WF_vars(BeginRefresh) /\ WF_vars(FinishRefresh)
        /\ SF_vars(Probe /\ ~busy /\ owner = "none") /\ WF_vars(Spawn)
        /\ SF_vars(Stage) /\ WF_vars(Merge) /\ SF_vars(Publish)

WorkRetained == Eligible => pending \/ due
WithinLimit == segments \in 1..Limit /\ inputs <= segments
SafePublication ==
    [][ /\ (epoch' # epoch => ~busy /\ ~stale /\ owner = "ready"
                               /\ segments' + inputs = segments + 1)
        /\ (segments' < segments => epoch' # epoch)
        /\ (launching' < launching /\ owner # "none" => worker' = worker)
      ]_vars

\* A toggling publication epoch detects real progress even when concurrent
\* appends replenish the backlog faster than one merge can drain it.
MakesProgress == \A b \in BOOLEAN : (Eligible /\ epoch = b) ~> (epoch # b)
AcceptsRetry == blocked ~> ~blocked
Drains == (~writing) ~> [](~Eligible /\ ~pending /\ launching = 0 /\ owner = "none")
=============================================================================
