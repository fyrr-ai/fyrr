-------------------------- MODULE BatchRecovery --------------------------
EXTENDS Naturals
CONSTANT Fault
ASSUME Fault \in {"none", "confirmMixed", "confirmSuffix", "ignoreCounts",
                  "reuseReceipt", "reuseExpired", "rejectBoundary"}

\* The head-only branch of Tried::published. A is keyed, B may be unkeyed.
\* Both were skipped. Their CAS at generation zero lost its reply and is
\* now fenced. A and B have distinct keys issued at generation zero.
VARIABLES mixed, landed, generation, a, b, difference, one, two, retry
vars == <<mixed, landed, generation, a, b, difference, one, two, retry>>
Window == 16
Width == IF mixed THEN 1 ELSE 2

Init ==
    /\ mixed \in BOOLEAN /\ landed \in BOOLEAN
    /\ generation = IF landed THEN Width ELSE 0
    /\ a = landed /\ b = (landed /\ ~mixed) /\ difference = "none"
    /\ one = "waiting" /\ two = "waiting" /\ retry = "waiting"

\* An independent writer can fill slot 1 with X or replay A, even with
\* different counts. A different payload under A's key conflicts on retry.
OtherFirst ==
    /\ one = "waiting"
    /\ generation = 0 /\ generation' = 1
    /\ difference' \in {"none", "counts", "payload", "foreign"}
    /\ a' = (difference' \in {"none", "counts"})
    /\ UNCHANGED <<mixed, landed, b, one, two, retry>>

OtherSecond ==
    /\ one = "waiting"
    /\ generation = 1 /\ generation' = 2
    /\ b' \in IF mixed THEN {FALSE} ELSE BOOLEAN
    /\ UNCHANGED <<mixed, landed, a, difference, one, two, retry>>

\* Collapse unrelated successes between the window boundaries.
Fill ==
    /\ one = "waiting"
    /\ generation = 2 /\ generation' = Window
    /\ UNCHANGED <<mixed, landed, a, b, difference, one, two, retry>>

EvictFirst ==
    /\ one = "waiting"
    /\ generation \in {2, Window} /\ generation' = Window + 1
    /\ a' = FALSE /\ difference' = "none"
    /\ UNCHANGED <<mixed, landed, b, one, two, retry>>

EvictSecond ==
    /\ one = "waiting"
    /\ generation = Window + 1 /\ generation' = Window + 2 /\ b' = FALSE
    /\ UNCHANGED <<mixed, landed, a, difference, one, two, retry>>

\* A visible mismatch disproves our CAS. A missing prefix cannot.
\* Only a complete keyed group proves every answer from the receipts.
Miss == generation < Width
    \/ (generation <= Window /\ (~a \/ (difference = "counts" /\ Fault # "ignoreCounts")))
    \/ (~mixed /\ generation <= Window + 1 /\ ~b)
Confirmed == (generation <= Window \/ Fault = "confirmSuffix")
    /\ (~mixed \/ Fault = "confirmMixed")
Resolve ==
    /\ one = "waiting"
    /\ one' = IF Miss THEN "requeue" ELSE IF Confirmed \/ a THEN "ok" ELSE "unknown"
    /\ two' = IF Miss THEN "requeue" ELSE IF Confirmed \/ b THEN "ok" ELSE "unknown"
    /\ UNCHANGED <<mixed, landed, generation, a, b, difference, retry>>

\* Client repeats A after restart. Classify the request before execution.
Retry ==
    /\ one # "waiting" /\ retry = "waiting"
    /\ retry' = IF a /\ Fault # "reuseReceipt" THEN "ok"
                ELSE IF difference = "payload" THEN "conflict"
                ELSE IF (generation > Window /\ Fault # "reuseExpired")
                        \/ (generation = Window /\ Fault = "rejectBoundary")
                     THEN "expired" ELSE "new"
    /\ UNCHANGED <<mixed, landed, generation, a, b, difference, one, two>>

Next == OtherFirst \/ OtherSecond \/ Fill \/ EvictFirst \/ EvictSecond \/ Resolve \/ Retry
Spec == Init /\ [][Next]_vars

NoFalseAnswer == (one = "ok" => a /\ difference # "counts") /\ (two = "ok" => b)
LandedAnswers == landed /\ one # "waiting" =>
    one = (IF a THEN "ok" ELSE "unknown") /\ two = (IF b THEN "ok" ELSE "unknown")
NoDuplicate == retry = "new" => ~a /\ difference # "payload" /\ generation <= Window
RetryEvidence == retry # "waiting" =>
    /\ (retry = "ok") = a
    /\ (retry = "conflict") = (difference = "payload")
    /\ (retry = "expired") = (generation > Window)
=============================================================================
