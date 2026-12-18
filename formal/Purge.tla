------------------------------ MODULE Purge ------------------------------
EXTENDS Naturals
CONSTANT Fault
ASSUME Fault \in {"none", "staleBatch", "earlyRelease", "blindRelease", "adopt", "noDeadline"}

\* Run 1 wrote the deletion fence and removed the head. Run 2 arrives later
\* and takes the fence over. Either can pause with a listing, a checked
\* batch or a conditional fence delete. The fence counts its versions.
VARIABLES head, fence, held, objects, phase, pending, admitted, finishing, newFence
vars == <<head, fence, held, objects, phase, pending, admitted, finishing, newFence>>
Runs == {1, 2}
Replaced == 9
Init ==
    /\ head = 1 /\ fence = 1 /\ objects = {"shared", "old"}
    /\ held = [i \in Runs |-> IF i = 1 THEN 1 ELSE 0]
    /\ phase = "draining" /\ newFence = FALSE
    /\ pending = [i \in Runs |-> {}] /\ admitted = {} /\ finishing = {}

Unpublish ==
    /\ head = 1 /\ head' = 0
    /\ UNCHANGED <<fence, held, objects, phase, pending, admitted, finishing, newFence>>

\* A run that finds the fence of another replaces it and waits one lease
\* interval again. Adopting the same fence was the behavior before.
Takeover(i) ==
    /\ head = 0 /\ fence \in 1..2 /\ held[i] = 0
    /\ IF Fault = "adopt"
       THEN held' = [held EXCEPT ![i] = fence] /\ UNCHANGED <<fence, phase>>
       ELSE /\ fence' = fence + 1 /\ held' = [held EXCEPT ![i] = fence + 1]
            /\ phase' = "draining"
    /\ UNCHANGED <<head, objects, pending, admitted, finishing, newFence>>

\* One monotonic lease interval for outstanding workers, then one after
\* the first empty listing. A late object needs another cleanup pass.
\* A batch checked against a replaced fence is sent within half an
\* interval or dropped, so none is outstanding when the wait ends.
Drain ==
    /\ head = 0 /\ phase = "draining" /\ phase' = "cleaning"
    /\ Fault = "noDeadline" \/ \A i \in admitted : held[i] = fence
    /\ UNCHANGED <<head, fence, held, objects, pending, admitted, finishing, newFence>>

LateObject ==
    /\ head = 0 /\ fence # 0 /\ phase # "quiet" /\ "late" \notin objects
    /\ objects' = objects \cup {"late"}
    /\ UNCHANGED <<head, fence, held, phase, pending, admitted, finishing, newFence>>

List(i) ==
    /\ fence = held[i] /\ head = 0 /\ phase \in {"cleaning", "quiet"} /\ objects # {}
    /\ pending[i] = {} /\ i \notin finishing
    /\ pending' = [pending EXCEPT ![i] = objects]
    /\ UNCHANGED <<head, fence, held, objects, phase, admitted, finishing, newFence>>

\* One key stands for a batch. Revalidate the held fence before EACH batch.
Admit(i) ==
    /\ pending[i] # {} /\ i \notin admitted
    /\ fence = held[i] \/ Fault = "staleBatch"
    /\ admitted' = admitted \cup {i}
    /\ UNCHANGED <<head, fence, held, objects, phase, pending, finishing, newFence>>

\* A process can pause between fence_held and delete_all.
Batch(i) ==
    /\ i \in admitted /\ admitted' = admitted \ {i}
    /\ \E key \in pending[i] :
        /\ objects' = objects \ {key}
        /\ pending' = [pending EXCEPT ![i] = @ \ {key}]
    /\ UNCHANGED <<head, fence, held, phase, finishing, newFence>>

\* The deadline of a checked batch passes: the run stops without sending it.
Expire(i) ==
    /\ i \in admitted /\ admitted' = admitted \ {i}
    /\ pending' = [pending EXCEPT ![i] = {}]
    /\ UNCHANGED <<head, fence, held, objects, phase, finishing, newFence>>

FirstEmpty ==
    /\ phase = "cleaning" /\ objects = {} /\ phase' = "settling"
    /\ UNCHANGED <<head, fence, held, objects, pending, admitted, finishing, newFence>>

WaitAgain ==
    /\ phase = "settling" /\ phase' = "quiet"
    /\ UNCHANGED <<head, fence, held, objects, pending, admitted, finishing, newFence>>

FinalList(i) ==
    /\ fence = held[i] /\ pending[i] = {} /\ i \notin finishing
    /\ objects = {} /\ (phase = "quiet" \/ Fault = "earlyRelease")
    /\ finishing' = finishing \cup {i}
    /\ UNCHANGED <<head, fence, held, objects, phase, pending, admitted, newFence>>

Release(i) ==
    /\ i \in finishing /\ (fence = held[i] \/ Fault = "blindRelease")
    /\ fence' = 0 /\ finishing' = finishing \ {i}
    /\ UNCHANGED <<head, held, objects, phase, pending, admitted, newFence>>

\* No operational precondition: the name is free once the fence is gone.
Recreate ==
    /\ head = 0 /\ fence = 0 /\ objects = {}
    /\ head' = 2 /\ objects' = {"shared"}
    /\ UNCHANGED <<fence, held, phase, pending, admitted, finishing, newFence>>

FenceReplacement ==
    /\ head = 2 /\ ~newFence /\ newFence' = TRUE /\ fence' = Replaced
    /\ UNCHANGED <<head, held, objects, phase, pending, admitted, finishing>>

Next ==
    \/ Unpublish \/ Drain \/ LateObject \/ FirstEmpty \/ WaitAgain \/ Recreate \/ FenceReplacement
    \/ \E i \in Runs :
        Takeover(i) \/ List(i) \/ Admit(i) \/ Batch(i) \/ Expire(i) \/ FinalList(i) \/ Release(i)
Spec == Init /\ [][Next]_vars

FenceLast == (head = 0 /\ fence = 0) => phase = "quiet" /\ objects = {}
ReplacementIntact == head = 2 => objects = {"shared"}
NewFenceIntact == newFence => fence = Replaced
=============================================================================
