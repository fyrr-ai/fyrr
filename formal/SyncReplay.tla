--------------------------- MODULE SyncReplay ---------------------------
EXTENDS Naturals
CONSTANT Fault
ASSUME Fault \in {"none", "earlyCursor", "skipLink", "trustOrphan", "ignoreRights", "keepGrant", "stall"}

\* Logical positions in one replayable source, independent of physical
\* envelope IDs. Update, delete, then the return of older content.
VARIABLES log, cursor, loss, mark, applied, permissions, grant, fresh, visible
vars == <<log, cursor, loss, mark, applied, permissions, grant, fresh, visible>>

Init ==
    /\ log = {} /\ cursor = 0 /\ loss = "none"
    /\ mark = 0 /\ applied = {}
    /\ permissions = "idle" /\ grant = TRUE /\ fresh = FALSE /\ visible = TRUE

\* A worker prepares a durable envelope before advancing its cursor.
Prepare ==
    /\ loss # "lost" /\ cursor < 3 /\ cursor + 1 \notin log
    /\ log' = log \cup {cursor + 1}
    /\ UNCHANGED <<cursor, loss, mark, applied, permissions, grant, fresh, visible>>

Confirm ==
    /\ loss # "lost" /\ cursor < 3
    /\ cursor + 1 \in log \/ Fault = "earlyCursor"
    /\ cursor' = cursor + 1
    /\ UNCHANGED <<log, loss, mark, applied, permissions, grant, fresh, visible>>

LoseCursor ==
    /\ loss = "none" /\ log # {} /\ loss' = "lost"
    /\ UNCHANGED <<log, cursor, mark, applied, permissions, grant, fresh, visible>>

\* follow confirms only the published watermark. The new lease leaves
\* orphaned envelopes off its chain. The source can supply them again.
Recover ==
    /\ loss = "lost" /\ Fault # "stall"
    /\ mark' = IF Fault = "trustOrphan" THEN cursor ELSE mark
    /\ cursor' = mark' /\ log' = 1..mark' /\ loss' = "recovered"
    /\ UNCHANGED <<applied, permissions, grant, fresh, visible>>

\* An independent permissions cursor confirms a revoke. A missing link
\* holds back content until repaired and the revoke has been published.
Revoke ==
    /\ permissions = "idle" /\ permissions' \in {"broken", "ready"}
    /\ UNCHANGED <<log, cursor, loss, mark, applied, grant, fresh, visible>>
Repair ==
    /\ permissions = "broken" /\ permissions' = "ready"
    /\ UNCHANGED <<log, cursor, loss, mark, applied, grant, fresh, visible>>
ApplyRevoke ==
    /\ permissions = "ready" /\ permissions' = "revoked"
    /\ grant' = FALSE /\ visible' = FALSE
    /\ UNCHANGED <<log, cursor, loss, mark, applied, fresh>>

Commit ==
    /\ loss # "lost" /\ mark < cursor
    /\ permissions \in {"idle", "revoked"} \/ Fault = "ignoreRights"
    /\ mark' = IF Fault = "skipLink" THEN cursor ELSE mark + 1
    /\ applied' = applied \cup {mark'}
    /\ grant' = IF mark' = 2 /\ Fault # "keepGrant" THEN FALSE ELSE grant
    /\ visible' = (mark' # 2 /\ grant')
    /\ UNCHANGED <<log, cursor, loss, permissions, fresh>>

\* A permission read after deletion can arrive before or after the row.
GrantAgain ==
    /\ mark >= 2 /\ ~fresh /\ permissions = "revoked"
    /\ fresh' = TRUE /\ grant' = TRUE /\ visible' = (mark = 3)
    /\ UNCHANGED <<log, cursor, loss, mark, applied, permissions>>

Next == Prepare \/ Confirm \/ LoseCursor \/ Recover \/ Revoke \/ Repair
        \/ ApplyRevoke \/ Commit \/ GrantAgain
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)

DurableCursor == 1..cursor \subseteq log
NoGap == applied = 1..mark /\ mark <= cursor
RightsFirst == [][mark' > mark => permissions \notin {"broken", "ready"}]_vars
NoResurrection == mark >= 2 /\ visible => mark = 3 /\ fresh
CaughtUp == <>[](mark = 3 /\ loss # "lost")
=============================================================================
