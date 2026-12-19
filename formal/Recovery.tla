----------------------------- MODULE Recovery -----------------------------
EXTENDS Naturals
CONSTANT Fault
ASSUME Fault \in {"none", "gapIsMiss", "sequenceOnly", "shareReceipt"}

\* The initial content CAS targets sequence 1. Its reply is lost. A later
\* lease has fenced it by the time Tried::published inspects the chain.
\* The group accepted one write and rejected its unkeyed companion.
VARIABLES seq, first, receipt, landed, answer, companion
vars == <<seq, first, receipt, landed, answer, companion>>

Init ==
    /\ landed \in BOOLEAN  \* Observer only, the writer cannot consult it.
    /\ seq = IF landed THEN 1 ELSE 0
    /\ first = IF landed THEN "ours" ELSE "absent"
    /\ receipt \in IF landed THEN {TRUE, FALSE} ELSE {FALSE}
    /\ answer = "waiting" /\ companion = "waiting"

OtherWriter ==
    /\ answer = "waiting"
    /\ seq < 3 /\ seq' = seq + 1
    /\ first' = IF seq = 0 THEN "other" ELSE first
    /\ UNCHANGED <<receipt, landed, answer, companion>>

Trim ==
    /\ answer = "waiting"
    /\ seq > 1 /\ first # "gap" /\ first' = "gap"
    /\ UNCHANGED <<seq, receipt, landed, answer, companion>>

Evict ==
    /\ answer = "waiting"
    /\ receipt /\ receipt' = FALSE
    /\ UNCHANGED <<seq, first, landed, answer, companion>>

\* A retained receipt is for this exact key and payload. The manifest
\* at our sequence proves success only if its holder and epoch match.
Resolve ==
    /\ answer = "waiting"
    /\ answer' = IF first = "gap"
                   THEN IF Fault = "gapIsMiss" THEN "retry"
                        ELSE IF receipt THEN "ok" ELSE "unknown"
                   ELSE IF first = "ours" \/ (Fault = "sequenceOnly" /\ seq > 0)
                        THEN "ok" ELSE "retry"
    /\ companion' = IF first = "gap"
                    THEN IF Fault = "shareReceipt" /\ receipt THEN "ok" ELSE "unknown"
                    ELSE IF first = "ours" THEN "rejected" ELSE "retry"
    /\ UNCHANGED <<seq, first, receipt, landed>>

Next == OtherWriter \/ Trim \/ Evict \/ Resolve
Spec == Init /\ [][Next]_vars

NoFalseSuccess == answer = "ok" => landed
RetryNeedsProof == answer = "retry" => ~landed /\ first # "gap"
SeparateAnswers == answer # "waiting" =>
    companion = (IF first = "gap" THEN "unknown" ELSE IF landed THEN "rejected" ELSE "retry")
EvidenceUsed == answer # "waiting" =>
    IF first = "gap" /\ ~receipt THEN answer = "unknown"
    ELSE answer = (IF landed THEN "ok" ELSE "retry")
=============================================================================
