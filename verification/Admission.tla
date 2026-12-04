----------------------------- MODULE Admission -----------------------------
EXTENDS Integers, FiniteSets

\* One tenant, fixed quota. Initially full: tasks 1..quota expire at tick 1.
\* Dispatchers 3 and 4 each serve a different ready task, not the incumbents'
\* catalog. Each task has one attempt. Time is monotone; leases last two ticks.
CONSTANTS LockRenewals, RefreshQuota
Tasks == 1..4
Jobs == 3..4
Ready == -1
Unread == -1

VARIABLES quota, now, due, pulse, first, turn, fresh, pending
vars == <<quota, now, due, pulse, first, turn, fresh, pending>>

\* due is committed: Ready, retired (0), or ACTIVE with a positive deadline.
\* pulse is private to each owner: idle (0), before row update (1), or the
\* uncommitted new deadline (>= 2). A pending UPDATE holds that attempt row.
Used == Cardinality({t \in Tasks : due[t] > now})
Readers == IF LockRenewals THEN {t \in Tasks : pulse[t] # 0} ELSE {}

Init ==
    /\ quota \in 1..2
    /\ now = 0
    /\ due = [t \in Tasks |-> IF t \in Jobs THEN Ready ELSE IF t <= quota THEN 1 ELSE 0]
    /\ pulse = [t \in Tasks |-> 0]
    /\ first = [j \in Jobs |-> Unread]
    /\ turn = 0
    /\ fresh = Unread
    /\ pending = 0

\* Dispatch.heartbeat: SHARE precedes FOR UPDATE and the clock sample.
\* Disabling SHARE leaves the attempt row lock and expiry test intact.
BeginPulse(t) ==
    /\ due[t] > 0 /\ pulse[t] = 0
    /\ ~LockRenewals \/ turn = 0
    /\ pulse' = [pulse EXCEPT ![t] = 1]
    /\ UNCHANGED <<quota, now, due, first, turn, fresh, pending>>

UpdatePulse(t) ==
    /\ pulse[t] = 1
    /\ pulse' = [pulse EXCEPT ![t] = IF due[t] > now THEN now + 2 ELSE 0]
    /\ UNCHANGED <<quota, now, due, first, turn, fresh, pending>>

CommitPulse(t) ==
    /\ pulse[t] >= 2
    /\ due' = [due EXCEPT ![t] = pulse[t]]
    /\ pulse' = [pulse EXCEPT ![t] = 0]
    /\ UNCHANGED <<quota, now, first, turn, fresh, pending>>

\* Live completion and expired reconciliation both retire the row. Neither
\* can race past a pending attempt UPDATE; another task can still finish.
Retire(t) ==
    /\ due[t] > 0 /\ pulse[t] < 2
    /\ due' = [due EXCEPT ![t] = 0]
    /\ UNCHANGED <<quota, now, pulse, first, turn, fresh, pending>>

\* DispatchQueue.HEADS: materialize the priority snapshot before
\* trying FOR NO KEY UPDATE SKIP LOCKED. A busy observer drops its sample.
Observe(j) ==
    /\ due[j] = Ready /\ first[j] = Unread /\ Used < quota
    /\ first' = [first EXCEPT ![j] = Used]
    /\ UNCHANGED <<quota, now, due, pulse, turn, fresh, pending>>

TryTurn(j) ==
    /\ first[j] # Unread /\ turn # j
    /\ IF turn = 0 /\ Readers = {}
       THEN /\ turn' = j /\ UNCHANGED first
       ELSE /\ first' = [first EXCEPT ![j] = Unread] /\ UNCHANGED turn
    /\ UNCHANGED <<quota, now, due, pulse, fresh, pending>>

\* Dispatch.start: new READ COMMITTED statement, tenant-wide
\* count, even for catalogs this dispatcher cannot service or reconcile.
Refresh ==
    /\ turn \in Jobs /\ fresh = Unread
    /\ fresh' = IF RefreshQuota THEN Used ELSE first[turn]
    /\ UNCHANGED <<quota, now, due, pulse, first, turn, pending>>

Start ==
    /\ fresh # Unread /\ fresh < quota /\ pending = 0
    /\ pending' = now + 2
    /\ UNCHANGED <<quota, now, due, pulse, first, turn, fresh>>

EndTurn ==
    /\ pending > 0 \/ fresh >= quota
    /\ due' = IF pending > 0 THEN [due EXCEPT ![turn] = pending] ELSE due
    /\ first' = [first EXCEPT ![turn] = Unread]
    /\ turn' = 0 /\ fresh' = Unread /\ pending' = 0
    /\ UNCHANGED <<quota, now, pulse>>

Tick ==
    /\ now < 2 /\ now' = now + 1
    /\ UNCHANGED <<quota, due, pulse, first, turn, fresh, pending>>

Next ==
    \/ \E j \in Jobs : Observe(j) \/ TryTurn(j)
    \/ Refresh \/ Start \/ EndTurn
    \/ \E t \in Tasks : BeginPulse(t) \/ UpdatePulse(t) \/ CommitPulse(t) \/ Retire(t)
    \/ Tick
    \/ /\ \A t \in Tasks : due[t] = 0 /\ pulse[t] = 0
       /\ UNCHANGED vars

QuotaRespected == Used <= quota
ExclusiveTurn == turn = 0 \/ Readers = {}
\* Before an insertion commits, no new occupant may invalidate its quota read.
SnapshotSound == fresh = Unread \/ Used <= fresh
=============================================================================
