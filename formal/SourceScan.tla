---------------------------- MODULE SourceScan ----------------------------
EXTENDS Naturals
CONSTANT Fault
ASSUME Fault \in {"none", "firstOnly", "partial"}
Roots == {"a", "b"}
VARIABLES pass, seen, first, failed, complete, removed
vars == <<pass, seen, first, failed, complete, removed>>

Init ==
    /\ pass = 1 /\ seen = {} /\ first = {}
    /\ failed = FALSE /\ complete = FALSE /\ removed = {}

Read ==
    /\ pass < 3 /\ ~failed
    /\ \E id \in Roots : seen' = seen \cup {id} /\ failed' = (id \in seen)
    /\ UNCHANGED <<pass, first, complete, removed>>

Fail ==
    /\ pass < 3 /\ ~failed /\ failed' = TRUE
    /\ UNCHANGED <<pass, seen, first, complete, removed>>

Confirm ==
    /\ pass = 1 /\ ~failed
    /\ first' = seen /\ seen' = {} /\ pass' = 2
    /\ UNCHANGED <<failed, complete, removed>>

Finish ==
    /\ pass = 2 /\ pass' = 3
    /\ complete' = ((~failed \/ Fault = "partial") /\ (first = seen \/ Fault = "firstOnly"))
    /\ removed' = IF complete' THEN Roots \ first ELSE {}
    /\ UNCHANGED <<seen, first, failed>>

Next == Read \/ Fail \/ Confirm \/ Finish
Spec == Init /\ [][Next]_vars

Confirmed == complete => pass = 3 /\ ~failed /\ first = seen
ExactRemoval == removed = IF pass = 3 /\ ~failed /\ first = seen THEN Roots \ seen ELSE {}
=============================================================================
