------------------------------ MODULE Purge ------------------------------
EXTENDS Naturals
CONSTANT Fault
ASSUME Fault \in {"none", "staleBatch", "earlyRelease", "blindRelease", "adopt", "reread", "noDeadline"}

\* Number runs by their successful fence writes. Run 1 unpublishes the head.
\* Run 2 may stop after takeover (e.g. a refused export). Run 3 can resume.
\* held[i] is zero until run i checks its token at the entrance to purge.
VARIABLES head, fence, held, objects, phase, pending, admitted, finishing, newFence, checked, stopped
vars == <<head, fence, held, objects, phase, pending, admitted, finishing, newFence, checked, stopped>>
Runs == 1..3
Replaced == 9
Init ==
    /\ head = 1 /\ fence = 1 /\ objects = {"shared", "old"}
    /\ held = [i \in Runs |-> 0] /\ checked = 0 /\ stopped = FALSE
    /\ phase = "draining" /\ newFence = FALSE
    /\ pending = [i \in Runs |-> {}] /\ admitted = {} /\ finishing = {}

Unpublish ==
    /\ head = 1 /\ head' = 0
    /\ UNCHANGED <<fence, held, objects, phase, pending, admitted, finishing, newFence, checked, stopped>>

\* A run that finds the fence of another replaces it and waits one lease
\* interval again. Adopting the same fence was the behavior before.
Takeover(i) ==
    /\ head = 0 /\ fence \in 1..2 /\ i = fence + 1 /\ held[i] = 0
    /\ IF Fault = "adopt"
       THEN held' = [held EXCEPT ![i] = fence] /\ UNCHANGED <<fence, phase>>
       ELSE /\ fence' = i /\ UNCHANGED held /\ phase' = "draining"
    /\ UNCHANGED <<head, objects, pending, admitted, finishing, newFence, checked, stopped>>

\* A takeover can intervene between writing the fence and this read.
\* A stopped run keeps its own stale token, so it cannot list or release.
EnterPurge(i) ==
    /\ head = 0 /\ fence \in Runs /\ i <= fence /\ held[i] = 0
    /\ held' = [held EXCEPT ![i] = IF Fault = "reread" THEN fence ELSE i]
    /\ checked' = i /\ stopped' = (held'[i] # fence)
    /\ UNCHANGED <<head, fence, objects, phase, pending, admitted, finishing, newFence>>

\* One monotonic lease interval for outstanding workers, then one after
\* the first empty listing. A late object needs another cleanup pass.
\* A batch checked against a replaced fence is sent within half an
\* interval or dropped, so none is outstanding when the wait ends.
Drain ==
    /\ head = 0 /\ fence \in Runs /\ held[fence] = fence /\ phase = "draining" /\ phase' = "cleaning"
    /\ Fault = "noDeadline" \/ \A i \in admitted : held[i] = fence
    /\ UNCHANGED <<head, fence, held, objects, pending, admitted, finishing, newFence, checked, stopped>>

LateObject ==
    /\ head = 0 /\ fence # 0 /\ phase # "quiet" /\ "late" \notin objects
    /\ objects' = objects \cup {"late"}
    /\ UNCHANGED <<head, fence, held, phase, pending, admitted, finishing, newFence, checked, stopped>>

List(i) ==
    /\ fence # 0 /\ fence = held[i] /\ head = 0 /\ phase \in {"cleaning", "quiet"} /\ objects # {}
    /\ pending[i] = {} /\ i \notin finishing
    /\ pending' = [pending EXCEPT ![i] = objects]
    /\ UNCHANGED <<head, fence, held, objects, phase, admitted, finishing, newFence, checked, stopped>>

\* One key stands for a batch. Revalidate the held fence before EACH batch.
Admit(i) ==
    /\ pending[i] # {} /\ i \notin admitted
    /\ fence = held[i] \/ Fault = "staleBatch"
    /\ admitted' = admitted \cup {i}
    /\ UNCHANGED <<head, fence, held, objects, phase, pending, finishing, newFence, checked, stopped>>

\* A process can pause between fence_held and delete_all.
Batch(i) ==
    /\ i \in admitted /\ admitted' = admitted \ {i}
    /\ \E key \in pending[i] :
        /\ objects' = objects \ {key}
        /\ pending' = [pending EXCEPT ![i] = @ \ {key}]
    /\ UNCHANGED <<head, fence, held, phase, finishing, newFence, checked, stopped>>

\* The deadline of a checked batch passes: the run stops without sending it.
Expire(i) ==
    /\ i \in admitted /\ admitted' = admitted \ {i}
    /\ pending' = [pending EXCEPT ![i] = {}]
    /\ UNCHANGED <<head, fence, held, objects, phase, finishing, newFence, checked, stopped>>

FirstEmpty ==
    /\ phase = "cleaning" /\ objects = {} /\ phase' = "settling"
    /\ UNCHANGED <<head, fence, held, objects, pending, admitted, finishing, newFence, checked, stopped>>

WaitAgain ==
    /\ phase = "settling" /\ phase' = "quiet"
    /\ UNCHANGED <<head, fence, held, objects, pending, admitted, finishing, newFence, checked, stopped>>

FinalList(i) ==
    /\ fence # 0 /\ fence = held[i] /\ pending[i] = {} /\ i \notin finishing
    /\ objects = {} /\ (phase = "quiet" \/ Fault = "earlyRelease")
    /\ finishing' = finishing \cup {i}
    /\ UNCHANGED <<head, fence, held, objects, phase, pending, admitted, newFence, checked, stopped>>

Release(i) ==
    /\ i \in finishing /\ (fence = held[i] \/ Fault = "blindRelease")
    /\ fence' = 0 /\ finishing' = finishing \ {i}
    /\ UNCHANGED <<head, held, objects, phase, pending, admitted, newFence, checked, stopped>>

\* No operational precondition: the name is free once the fence is gone.
Recreate ==
    /\ head = 0 /\ fence = 0 /\ objects = {}
    /\ head' = 2 /\ objects' = {"shared"}
    /\ UNCHANGED <<fence, held, phase, pending, admitted, finishing, newFence, checked, stopped>>

FenceReplacement ==
    /\ head = 2 /\ ~newFence /\ newFence' = TRUE /\ fence' = Replaced
    /\ UNCHANGED <<head, held, objects, phase, pending, admitted, finishing, checked, stopped>>

Next ==
    \/ Unpublish \/ Drain \/ LateObject \/ FirstEmpty \/ WaitAgain \/ Recreate \/ FenceReplacement
    \/ \E i \in Runs :
        Takeover(i) \/ EnterPurge(i) \/ List(i) \/ Admit(i) \/ Batch(i) \/ Expire(i) \/ FinalList(i) \/ Release(i)
Spec == Init /\ [][Next]_vars

FenceLast == (head = 0 /\ fence = 0) => phase = "quiet" /\ objects = {}
ReplacementIntact == head = 2 => objects = {"shared"}
NewFenceIntact == newFence => fence = Replaced
=============================================================================
