--------------------------- MODULE Publication ---------------------------
EXTENDS Naturals, FiniteSets, Sequences
CONSTANT Cleanup

\* Two catalogs, identical (tenant, key, workflow, input), requested version 0.
\* Initially no run or definition. Each version denotes a distinct fingerprint.
Clients == {"old", "new"}
Latest(c) == IF c = "old" THEN 1 ELSE 2

VARIABLES tx, runs, pins, outbox, aborted, lost
vars == <<tx, runs, pins, outbox, aborted, lost>>
Empty == [pc |-> "start", pin |-> {}, created |-> {}, reply |-> <<>>]
\* Fresh symbolic UUID on retry after rollback. An uncommitted reply isn't durable.
Proposal(c) == [id |-> <<c, c \in aborted>>, version |-> Latest(c)]

Init == /\ tx = [c \in Clients |-> Empty]
        /\ runs = {} /\ pins = {} /\ outbox = <<>>
        /\ aborted = {} /\ lost = [c \in Clients |-> <<>>]

Private == UNCHANGED <<runs, pins, outbox, aborted, lost>>

\* Submissions.create: first existing() missed; publish a transaction-local pin.
Propose(c) ==
    /\ tx[c].pc = "start" /\ runs = {}
    /\ tx' = [tx EXCEPT ![c].pin = {Latest(c)}, ![c].pc = "insert"]
    /\ Private
=============================================================================
