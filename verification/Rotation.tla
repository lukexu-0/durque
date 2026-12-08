------------------------------ MODULE Rotation ------------------------------
EXTENDS Naturals, Sequences
CONSTANT Bypass

\* Two saturated queues of unit-cost jobs, enough quota, no bucket gates. Each
\* dispatcher independently samples a head, tries the turn lock, then commits
\* (or aborts). A successful lock reads CURRENT credit, not sampled credit.
Workers == {1, 2}
Tenants == {1, 2}
VARIABLES weight, position, credit, seen, holder, log, aborted
vars == <<weight, position, credit, seen, holder, log, aborted>>
Leader == IF position[1] < position[2] THEN 1 ELSE 2
Quantum(t) == IF t = 1 THEN weight ELSE 1
Free(t) == \A w \in Workers : holder[w] # t
Done == Len(log) = 2 * (weight + 1)

Init == /\ weight \in 1..4 /\ position = [t \in Tenants |-> t]
        /\ credit = [t \in Tenants |-> 0] /\ seen = [w \in Workers |-> 0]
        /\ holder = seen /\ log = <<>> /\ aborted = {}

Sample(w) == /\ holder[w] = 0 /\ seen[w] = 0
             /\ seen' = [seen EXCEPT ![w] = position[Leader]]
             /\ UNCHANGED <<position, credit, holder, log, aborted>>

Reserve(w) ==
    LET pick == IF Bypass /\ ~Free(Leader) THEN 3 - Leader ELSE Leader IN
    /\ seen[w] # 0
    /\ holder' = [holder EXCEPT ![w] = IF seen[w] = position[Leader] /\ Free(pick) THEN pick ELSE 0]
    /\ seen' = [seen EXCEPT ![w] = 0]
    /\ UNCHANGED <<position, credit, log, aborted>>

Finish(w) ==
    LET t == holder[w] IN
    /\ t # 0 /\ holder' = [holder EXCEPT ![w] = 0] /\ UNCHANGED seen
    /\ \/ /\ w \notin aborted /\ aborted' = aborted \cup {w}
          /\ UNCHANGED <<position, credit, log>>
       \/ LET left == (IF credit[t] = 0 THEN Quantum(t) ELSE credit[t]) - 1 IN
          /\ credit' = [credit EXCEPT ![t] = left]
          /\ position' = [position EXCEPT ![t] = IF left = 0 THEN position[3-t] + 1 ELSE @]
          /\ log' = Append(log, t) /\ UNCHANGED aborted

Next == /\ UNCHANGED weight
        /\ \/ Done /\ UNCHANGED vars
           \/ ~Done /\ \E w \in Workers : Sample(w) \/ Reserve(w) \/ Finish(w)
Spec == Init /\ [][Next]_vars /\ WF_vars(Next) /\ \A w \in Workers : WF_vars(Finish(w) /\ ~Done /\ UNCHANGED weight)

\* Independent oracle over the committed stream. Failed starts buy no credit.
WeightedPrefix == \A n \in DOMAIN log : log[n] = IF n % (weight + 1) = 0 THEN 2 ELSE 1
BoundedCredit == \A t \in Tenants : credit[t] < Quantum(t)
Progress == <>Done
=============================================================================
