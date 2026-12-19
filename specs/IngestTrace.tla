----------------------------- MODULE IngestTrace -----------------------------
EXTENDS IngestRecovery

\* Find a shortest successful recovery through a specific process exit.
\* Restrict the environment to a single file edit. The other source stays
\* unchanged and witnesses preservation of unrelated IDs and vectors.
CONSTANT Cut, Revision
Start == Init /\ ~embed
Step ==
    \/ /\ source.f # Revision /\ Change /\ source'.d = 0 /\ source'.f \in {1, Revision}
    \/ /\ source.f = Revision
       /\ IF crashes = 0 /\ phase = Cut THEN Crash ELSE Advance

\* TLC dumps the path to this intentional violation as JSON. Exit after
\* CommitDelta is replayed at the terminal state of every witness.
NotRecovered == ~(crashes = 1 /\ phase = "idle" /\ pending = {} /\ checkpoint.f = Revision)
=============================================================================
