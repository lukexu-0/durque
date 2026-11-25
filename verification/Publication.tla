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

\* ON CONFLICT waits while another transaction holds the unique run key.
Insert(c) ==
    /\ tx[c].pc = "insert" /\ runs = {}
    /\ \A d \in Clients : tx[d].created = {}
    /\ tx' = [tx EXCEPT ![c].created = {Proposal(c)},
                        ![c].reply = Proposal(c).id, ![c].pc = "ready"]
    /\ Private

Conflict(c) ==
    /\ tx[c].pc = "insert" /\ runs # {}
    /\ tx' = [tx EXCEPT ![c].pin = IF Cleanup THEN {} ELSE @,
                        ![c].pc = "reread"]
    /\ Private

\* Fresh READ COMMITTED statement, not the failed INSERT's snapshot. Replays
\* need neither a matching latest version nor the winning catalog's code.
Existing(c) ==
    /\ tx[c].pc \in {"start", "reread"}
    /\ \E r \in runs : tx' = [tx EXCEPT ![c].reply = r.id, ![c].pc = "ready"]
    /\ Private

\* Caller owns commit. Its outbox uses a unique run ID (not arbitrary external
\* I/O). A lost acknowledgement retries the same request in a new transaction.
Commit(c, loseAck) ==
    LET t == tx[c] IN
    /\ t.pc = "ready" /\ (loseAck => lost[c] = <<>>)
    /\ runs' = runs \cup t.created
    /\ pins' = pins \cup t.pin
    /\ outbox' = IF outbox = <<t.reply>> THEN outbox ELSE Append(outbox, t.reply)
    /\ lost' = IF loseAck THEN [lost EXCEPT ![c] = t.reply] ELSE lost
    /\ tx' = [tx EXCEPT ![c] = IF loseAck THEN Empty ELSE
                   [Empty EXCEPT !.pc = "done", !.reply = t.reply]]
    /\ UNCHANGED aborted

Rollback(c) ==
    /\ tx[c].pc \in {"insert", "reread", "ready"}
    /\ c \notin aborted /\ lost[c] = <<>>
    /\ tx' = [tx EXCEPT ![c] = Empty]
    /\ aborted' = aborted \cup {c}
    /\ UNCHANGED <<runs, pins, outbox, lost>>

Done == \A c \in Clients : tx[c].pc = "done"
Next == \/ \E c \in Clients : Propose(c) \/ Insert(c) \/ Conflict(c) \/ Existing(c)
                              \/ Rollback(c) \/ Commit(c, TRUE) \/ Commit(c, FALSE)
        \/ Done /\ UNCHANGED vars

\* At most one rollback before commit and one lost acknowledgement per caller.
\* With these finite faults, weak fairness of any progress suffices.
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
Recovered == <>Done

OnePublication ==
    /\ Cardinality(runs) <= 1
    /\ \A r \in runs : r = Proposal(r.id[1]) /\ r.version \in pins
NoLeakedPin == pins \subseteq {r.version : r \in runs}
AtomicOutbox ==
    IF runs = {} THEN outbox = <<>> ELSE \A r \in runs : outbox = <<r.id>>
PrivateUntilCommit ==
    \A c \in Clients : /\ tx[c].pin \cap pins = {}
                       /\ tx[c].created # {} => runs = {}
StableReplay ==
    LET ids == {r.id : r \in runs} IN
    \A c \in Clients :
        /\ lost[c] # <<>> => lost[c] \in ids
        /\ (tx[c].pc \in {"ready", "done"} /\ tx[c].created = {}) => tx[c].reply \in ids
=============================================================================
