-------------------------- MODULE VerifiedAccess --------------------------
EXTENDS Naturals
CONSTANT Fault
ASSUME Fault \in {"none", "firstOnly", "ignoreVersion", "inherit", "keepDeleted", "losePurged", "keepPurgedGrant"}
VARIABLES served, proof, visible, confirmed, purged
vars == <<served, proof, visible, confirmed, purged>>
Revisions == {1, 2}
\* Zero means absent content or no grant. A read observes the revision
\* only if the principal saw the whole primary representation.
Init ==
    /\ served = 0 /\ proof = 0 /\ visible = FALSE /\ confirmed = 0 /\ purged = 0

Authorize ==
    \E first, second \in {0, 1, 2} :
        /\ first = second \/ Fault = "firstOnly"
        /\ proof' = IF Fault = "losePurged" /\ purged = first THEN 0 ELSE first
        /\ confirmed' = IF first = second THEN first ELSE 0
        /\ visible' = (served # 0 /\ first # 0 /\
                       (served = first \/ Fault = "ignoreVersion"))
        /\ UNCHANGED <<served, purged>>

Content ==
    \E incoming \in Revisions :
        /\ purged' = IF purged # 0 /\ incoming # proof THEN incoming ELSE 0
        /\ served' = IF purged' = 0 THEN incoming ELSE 0
        /\ visible' = (incoming = proof \/ (Fault = "inherit" /\ visible))
        /\ proof' = IF incoming = proof \/ (Fault = "keepPurgedGrant" /\ purged # 0)
                    THEN proof ELSE 0
        /\ confirmed' = IF incoming = confirmed THEN confirmed ELSE 0

Delete ==
    /\ served' = 0 /\ visible' = FALSE /\ confirmed' = 0
    /\ purged' = 0
    /\ proof' = IF Fault = "keepDeleted" THEN proof ELSE 0

\* The text disappears but its revision can still be checked for a new grant.
Maintain ==
    /\ served # 0 /\ ~visible
    /\ purged' = served /\ served' = 0
    /\ UNCHANGED <<visible, proof, confirmed>>

Next == Authorize \/ Content \/ Delete \/ Maintain
Spec == Init /\ [][Next]_vars

ExactAccess ==
    /\ visible = (served # 0 /\ served = confirmed)
    /\ (purged # 0 /\ confirmed = purged) => proof = confirmed
=============================================================================
