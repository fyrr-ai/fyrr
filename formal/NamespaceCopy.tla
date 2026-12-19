-------------------------- MODULE NamespaceCopy --------------------------
EXTENDS Naturals
CONSTANT Fault
ASSUME Fault \in {"none", "blindRenew", "blindRelease", "noDeadline",
                  "stealLive", "overwriteHead"}

\* Two copies have distinct claim versions. Start after the first has
\* staged its files and checked the deletion fence, before the final CAS.
VARIABLES owner, live, phase, published, author, created, checked, stopped
vars == <<owner, live, phase, published, author, created, checked, stopped>>
Init ==
    /\ owner = 1 /\ live = TRUE /\ phase = <<"renew", "idle">>
    /\ published = FALSE /\ author = 0 /\ created = FALSE /\ checked = 0 /\ stopped = FALSE

\* A renewal already sent can reach storage after expiry. A head PUT,
\* however, must finish or be abandoned before the claim can be taken.
Expire ==
    /\ live /\ live' = FALSE
    /\ phase' = IF phase[owner] = "ready" /\ Fault # "noDeadline"
                THEN [phase EXCEPT ![owner] = "closing"] ELSE phase
    /\ UNCHANGED <<owner, published, author, created, checked, stopped>>

\* Successful takeover, debris cleanup and staging up to the same CAS.
Takeover ==
    /\ owner = 1 /\ phase[2] = "idle" /\ ~published
    /\ ~live \/ Fault = "stealLive"
    /\ owner' = 2 /\ live' = TRUE /\ phase' = [phase EXCEPT ![2] = "renew"]
    /\ UNCHANGED <<published, author, created, checked, stopped>>

Renew(i) ==
    /\ phase[i] = "renew"
    /\ LET accepted == owner = i \/ Fault = "blindRenew"
           ready == accepted /\ live
       IN /\ owner' = IF accepted THEN i ELSE owner
          /\ phase' = [phase EXCEPT ![i] = IF ready THEN "ready" ELSE "done"]
          /\ checked' = i /\ stopped' = ~ready
    /\ UNCHANGED <<live, published, author, created>>

\* A creator admitted before the claim can still win the immutable head PUT.
Create ==
    /\ ~published /\ published' = TRUE /\ created' = TRUE /\ author' = 3
    /\ UNCHANGED <<owner, live, phase, checked, stopped>>

Publish(i) ==
    /\ phase[i] = "ready"
    /\ author' = IF ~published \/ Fault = "overwriteHead" THEN i ELSE author
    /\ published' = TRUE /\ phase' = [phase EXCEPT ![i] = "closing"]
    /\ UNCHANGED <<owner, live, created, checked, stopped>>

\* A failed copy also releases its claim. The conditional delete can
\* race a takeover if the process paused before sending it.
Abort(i) ==
    /\ phase[i] \in {"renew", "ready"}
    /\ phase' = [phase EXCEPT ![i] = "closing"]
    /\ UNCHANGED <<owner, live, published, author, created, checked, stopped>>

Release(i) ==
    /\ phase[i] = "closing"
    /\ phase' = [phase EXCEPT ![i] = "done"]
    /\ IF owner = i \/ Fault = "blindRelease"
       THEN owner' = 0 /\ live' = FALSE ELSE UNCHANGED <<owner, live>>
    /\ UNCHANGED <<published, author, created, checked, stopped>>

Next == Expire \/ Takeover \/ Create \/
    \E i \in 1..2 : Renew(i) \/ Publish(i) \/ Abort(i) \/ Release(i)
Spec == Init /\ [][Next]_vars

ClaimIntact == phase[2] \notin {"idle", "done"} => owner = 2
NoStalePublication == phase[2] # "idle" => author # 1
CreatorIntact == created => author = 3
=============================================================================
