-------------------------- MODULE Publication --------------------------
EXTENDS Naturals, Sequences

CONSTANT Fault
ASSUME Fault \in {"none", "forgetTaken", "ignoreCAS"}
VARIABLES ns, version, busy, history, req, committed
vars == <<ns, version, busy, history, req, committed>>

\* One unkeyed content request per process. Process 3 restarts process 1
\* with a new request. Only the first two processes can initially run.
Ids == 1..3
New == [phase |-> "idle", inc |-> 0, token |-> 0, base |-> <<>>,
        taken |-> FALSE, attempts |-> 0]

Init ==
    /\ ns = 1
    /\ version = 0
    /\ busy = FALSE
    /\ history = <<>>
    /\ req = [i \in Ids |-> New]
    /\ committed = {}  \* Observer only. Survives deletion and crashes.

Submit(i) ==
    /\ req[i].phase = "idle" /\ ns # 0
    /\ i # 3 \/ req[1].phase = "crashed"
    /\ req' = [req EXCEPT ![i].phase = "queued", ![i].inc = ns]
    /\ UNCHANGED <<ns, version, busy, history, committed>>

\* Acquire the lease on head.json and send a PUT with its version.
\* A lease can expire while the PUT is in flight.
Dispatch(i) ==
    /\ req[i].phase = "queued" /\ req[i].inc = ns
    /\ ~busy /\ req[i].attempts < 2
    /\ version' = version + 1 /\ busy' = TRUE
    /\ req' = [req EXCEPT ![i].phase = "sent", ![i].taken = TRUE,
                ![i].token = version', ![i].base = history, ![i].attempts = @ + 1]
    /\ UNCHANGED <<ns, history, committed>>

Expire ==
    /\ busy /\ busy' = FALSE
    /\ UNCHANGED <<ns, version, history, req, committed>>

\* LeaseGuard::publish. The candidate was built from the leased snapshot.
\* The store can still accept an outstanding PUT after a timeout or crash.
\* A successful CAS changes the version, so that PUT cannot land twice.
Publish(i) ==
    /\ req[i].phase \in {"sent", "uncertain", "crashed"} /\ req[i].taken
    /\ \/ req[i].token = version
       \* Force the stale PUT to arrive after the next writer published.
       \/ Fault = "ignoreCAS" /\ req[i].phase = "sent" /\ req[i].inc = ns
          /\ Len(history) > Len(req[i].base)
    /\ history' = Append(req[i].base, [id |-> i, epoch |-> req[i].token])
    /\ committed' = committed \cup {i}
    /\ version' = version + 1
    /\ req' = IF req[i].phase = "sent" THEN [req EXCEPT ![i].phase = "stored"]
              ELSE req
    /\ UNCHANGED <<ns, busy>>

\* A rejected or dropped PUT and a committed PUT with a lost response
\* both leave the writer uncertain. Only storage knows the difference.
LoseReply(i) ==
    /\ req[i].phase \in {"sent", "stored"}
    /\ req' = [req EXCEPT ![i].phase = "uncertain"]
    /\ UNCHANGED <<ns, version, busy, history, committed>>

\* A stale guard can fail locally or receive a definite CAS rejection.
FencedOut(i) ==
    /\ req[i].phase = "sent" /\ req[i].token # version
    /\ req' = [req EXCEPT ![i].phase = "fenced"]
    /\ UNCHANGED <<ns, version, busy, history, committed>>

Acknowledge(i) ==
    /\ req[i].phase = "stored"
    /\ req' = [req EXCEPT ![i].phase = "ok"]
    /\ UNCHANGED <<ns, version, busy, history, committed>>

\* Tried::published checks the attempted sequence and lease lineage.
\* A later lease fences the old PUT. Collapse its release into this step.
Recover(i) ==
    LET r == req[i]
        seq == Len(r.base) + 1
        found == seq <= Len(history) /\ history[seq].epoch = r.token
    IN  /\ r.phase = "uncertain" /\ r.inc = ns /\ ~busy
        /\ version' = version + 1
        /\ req' = IF found THEN [req EXCEPT ![i].phase = "ok"]
                  ELSE [req EXCEPT ![i].phase = "queued", ![i].taken = FALSE]
        /\ UNCHANGED <<ns, busy, history, committed>>

\* settle sees a missing head, group sees a new incarnation. Neither
\* can establish what happened to a PUT against the original head.
Refuse(i) ==
    /\ req[i].phase \in {"queued", "uncertain"} /\ req[i].inc # ns
    /\ ns = 0 \/ ~busy
    /\ req' = [req EXCEPT ![i].phase =
          IF req[i].taken /\ Fault # "forgetTaken" THEN "unknown" ELSE "changed"]
    /\ UNCHANGED <<ns, version, busy, history, committed>>

Delete ==
    /\ ns = 1 /\ ~busy
    /\ ns' = 0 /\ version' = version + 1 /\ history' = <<>>
    /\ UNCHANGED <<busy, req, committed>>

Recreate ==
    /\ ns = 0 /\ ns' = 2 /\ version' = version + 1
    /\ UNCHANGED <<busy, history, req, committed>>

Crash ==
    /\ req[1].phase \in {"queued", "sent", "stored", "uncertain"}
    /\ req' = [req EXCEPT ![1].phase = "crashed"]
    /\ UNCHANGED <<ns, version, busy, history, committed>>

Next ==
    \/ Expire \/ Delete \/ Recreate \/ Crash
    \/ \E i \in Ids : Submit(i) \/ Dispatch(i) \/ Publish(i) \/ LoseReply(i)
                     \/ FencedOut(i) \/ Acknowledge(i) \/ Recover(i) \/ Refuse(i)

Spec == Init /\ [][Next]_vars

\* Compare the data actually installed with the independent commit record.
Current == {i \in committed : req[i].inc = ns}
InHistory == {history[k].id : k \in DOMAIN history}
Durable == /\ InHistory = Current
           /\ \A i \in Ids : req[i].phase = "ok" => i \in committed
NoFalseRefusal == \A i \in committed : req[i].phase # "changed"
AtMostOnce == \A j, k \in DOMAIN history : history[j].id = history[k].id => j = k
RetrySafe == \A i \in Ids : req[i].phase = "queued" => (~req[i].taken /\ i \notin committed)
Fenced == [][\A i \in committed' \ committed :
                req[i].token = version /\ req[i].inc = ns]_vars
\* Even if a PUT did not land, losing its evidence precludes a definite reply.
RefusalEvidence == [][\A i \in Ids :
    (req[i].phase # req'[i].phase /\ req'[i].phase \in {"changed", "unknown"})
    => (req'[i].phase = "unknown" <=> req[i].phase = "uncertain")]_vars
=============================================================================
