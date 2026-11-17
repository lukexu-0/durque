----------------------------- MODULE Admission -----------------------------
EXTENDS Integers, FiniteSets

\* One tenant, fixed quota. Initially full: tasks 1..quota expire at tick 1.
\* Dispatchers 3 and 4 each serve a different ready task, not the incumbents'
\* catalog. Each task has one attempt. Time is monotone; leases last two ticks.
CONSTANT LockRenewals
Tasks == 1..4
Jobs == 3..4
Ready == -1
Unread == -1

VARIABLES quota, now, due, pulse, first, turn, fresh, pending
vars == <<quota, now, due, pulse, first, turn, fresh, pending>>
=============================================================================
