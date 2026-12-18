---------------------------- MODULE Revocation ----------------------------
EXTENDS Naturals
CONSTANT Fault
ASSUME Fault \in {"none", "skipRecheck", "ignoreFloor", "ignoreKey", "ignoreIdentity", "ignoreIncarnation"}

\* Head 2 changes only content. Head 3 revokes through the row policy or
\* identity. Head 4 is missing. Head 5 reuses generation numbers at the
\* same path, with a different namespace incarnation.
VARIABLES kind, head, seen, pin, admitted, keyLive, reply
vars == <<kind, head, seen, pin, admitted, keyLive, reply>>
Inc(h) == IF h = 5 THEN 2 ELSE 1
Policy(h) == IF h = 3 /\ kind = "row" THEN 2 ELSE 1
Identity(h) == IF h = 3 /\ kind = "identity" THEN 2 ELSE 1
Floor(h) == IF Policy(h) = 2 THEN 3 ELSE 1

Init ==
    /\ kind \in {"row", "identity"}
    /\ head = 1 /\ seen = 1 /\ pin = 1
    /\ admitted = 0 /\ keyLive = TRUE /\ reply = "pending"

Publish ==
    /\ reply = "pending"
    /\ head < 5 /\ head' \in IF head = 1 THEN {2, 3} ELSE {head + 1}
    /\ UNCHANGED <<kind, seen, pin, admitted, keyLive, reply>>

Observe ==
    /\ reply = "pending"
    /\ head > seen /\ seen' = head
    /\ UNCHANGED <<kind, head, pin, admitted, keyLive, reply>>

SwitchPin ==
    /\ reply = "pending"
    /\ admitted = 0 /\ seen # 4 /\ pin # seen /\ pin' = seen
    /\ UNCHANGED <<kind, head, seen, admitted, keyLive, reply>>

RevokeKey ==
    /\ reply = "pending"
    /\ keyLive /\ keyLive' = FALSE
    /\ UNCHANGED <<kind, head, seen, pin, admitted, reply>>

\* authorization checks the policy floor before the pinned row mask is used.
SelectRow ==
    /\ reply = "pending"
    /\ admitted = 0 /\ keyLive /\ seen # 4 /\ Inc(seen) = Inc(pin)
    /\ Identity(seen) = 1 /\ Policy(pin) = 1
    /\ pin >= Floor(seen) \/ Fault = "ignoreFloor"
    /\ admitted' = seen
    /\ UNCHANGED <<kind, head, seen, pin, keyLive, reply>>

\* check_answer and deliver. Row-dependent errors disclose information too.
Deliver ==
    /\ reply = "pending"
    /\ admitted # 0
    /\ LET valid == seen # 4
                   /\ (Inc(seen) = Inc(pin) \/ Fault = "ignoreIncarnation")
                   /\ Policy(seen) = Policy(admitted)
                   /\ (Identity(seen) = Identity(admitted) \/ Fault = "ignoreIdentity")
       IN reply' \in IF (valid \/ Fault = "skipRecheck") /\ (keyLive \/ Fault = "ignoreKey")
                     THEN {"row", "scanLimit"} ELSE {"refused"}
    /\ UNCHANGED <<kind, head, seen, pin, admitted, keyLive>>

Next == Publish \/ Observe \/ SwitchPin \/ RevokeKey \/ SelectRow \/ Deliver
Spec == Init /\ [][Next]_vars

\* The reader is bound by the last observation at hand-off, not by an
\* unseen storage write. The replacement can serve only its own publication.
NoDisclosure == reply \in {"row", "scanLimit"} =>
    keyLive /\ (seen < 3 \/ (seen = 5 /\ pin = 5))
=============================================================================
