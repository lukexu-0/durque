----------------------------- MODULE Fencing -----------------------------
EXTENDS Naturals, Sequences, FiniteSets

\* One forward step. A fresh fence identifies the entire immutable owner tuple;
\* odd/even fences are the primary/hedge of a round. Backoff and hedge delays
\* are abstracted away. The database clock is monotone; expiry is exclusive.
CONSTANTS Rounds, Lifetime, Horizon, Recheck
Fences == 1..(2 * Rounds)
Primary(r) == 2 * r - 1
Hedge(r) == 2 * r
Tokens == {"a", "b"}
Row(state, due) == [state |-> state, due |-> due]
Idle == [pc |-> "idle", fence |-> 0, checked |-> 0, due |-> 0]

VARIABLES now, speculate, round, step, rows, effects, receipts, writes, progress, tx
checkpoints == <<receipts, writes, progress>>
durable == <<round, step, rows, effects, checkpoints>>
WithState(s) == {f \in Fences : rows[f].state = s}
Active == WithState("Active")
Live(f) == f \in Active /\ now < rows[f].due

Init ==
    /\ now = 0 /\ speculate \in BOOLEAN /\ round = 0 /\ step = "Ready"
    /\ rows = [f \in Fences |-> Row("Unused", 0)] /\ tx = Idle
    /\ effects = <<>> /\ receipts = {} /\ writes = <<>> /\ progress = ""

\* Dispatch.start permits one hedge only while the primary is live.
Claim ==
    /\ step = "Ready" /\ round < Rounds
    /\ step' = "Running" /\ round' = round + 1
    /\ rows' = [rows EXCEPT ![Primary(round + 1)] = Row("Active", now + Lifetime)]
    /\ UNCHANGED <<effects, checkpoints, tx>>

Speculate ==
    /\ speculate /\ step = "Running" /\ Live(Primary(round))
    /\ Hedge(round) \in WithState("Unused")
    /\ rows' = [rows EXCEPT ![Hedge(round)] = Row("Active", now + Lifetime)]
    /\ UNCHANGED <<round, step, effects, checkpoints, tx>>

\* Transitions.unsuccessful counts the last sibling, including an expired
\* but not yet reaped ACTIVE row, before spending the shared retry budget.
Retire(f, reason) ==
    /\ rows' = [rows EXCEPT ![f] = Row(reason, 0)]
    /\ step' = IF Active # {f} THEN "Running"
               ELSE IF round < Rounds THEN "Ready" ELSE "Failed"
    /\ UNCHANGED <<round, effects, checkpoints>>

Reap(f) ==
    /\ now >= rows[f].due /\ Retire(f, "Expired") /\ UNCHANGED tx

\* Another step exhausted its retries, or this step has a winning fence.
RevokeExcept(winner) ==
    [f \in Fences |-> IF f \notin Active THEN rows[f]
                     ELSE Row(IF f = winner THEN "Won" ELSE "Revoked", 0)]
Cancel ==
    /\ step = "Running" /\ step' = "Cancelled" /\ rows' = RevokeExcept(0)
    /\ UNCHANGED <<round, effects, checkpoints, tx>>

\* Even retired deliveries can be presented again. One transaction at a time
\* holds the run lock. Model a successful early time predicate in BOTH variants:
\* expired inputs can be rejected immediately since renewals cannot revive them.
Deliver(f) ==
    /\ tx' = [Idle EXCEPT !.pc = "precheck", !.fence = f]
    /\ UNCHANGED durable
Precheck ==
    /\ tx.pc = "precheck"
    /\ tx' = IF Live(tx.fence) THEN [tx EXCEPT !.pc = "waiting"] ELSE Idle
    /\ UNCHANGED durable

\* A pure row-lock wait need not change the tuple. Tick can interleave before
\* LockAttempt; a heartbeat may also extend the row until we acquire its lock.
Renew(f) ==
    /\ Live(f) /\ rows[f].due < now + Lifetime
    /\ tx.fence # f \/ tx.pc \notin {"locked", "validated"}
    /\ rows' = [rows EXCEPT ![f].due = now + Lifetime]
    /\ UNCHANGED <<round, step, effects, checkpoints, tx>>
LockAttempt ==
    /\ tx.pc = "waiting" /\ tx' = [tx EXCEPT !.pc = "locked"]
    /\ UNCHANGED durable

\* Attempts.FENCED: sample clock_timestamp() AFTER the materialized FOR UPDATE.
Validate ==
    /\ tx.pc = "locked"
    /\ tx' = IF tx.fence \in Active /\ (~Recheck \/ now < rows[tx.fence].due)
             THEN [tx EXCEPT !.pc = "validated", !.checked = now] ELSE Idle
    /\ UNCHANGED durable

\* Count physical SQL writes, not a set: identical duplicates must be visible.
Publish ==
    /\ step' = "Succeeded" /\ rows' = RevokeExcept(tx.fence)
    /\ effects' = Append(effects, tx.fence) /\ UNCHANGED <<round, checkpoints>>
Save(t) ==
    /\ ~speculate /\ UNCHANGED <<round, step, rows, effects>>
    /\ receipts' = receipts \cup {t}
    /\ IF t \in receipts THEN UNCHANGED <<writes, progress>>
       ELSE /\ writes' = Append(writes, t) /\ progress' = t

\* COMMIT publishes everything together. The observed stamp survives for one
\* state; a rollback from validated releases both locks without publishing.
Commit ==
    /\ tx.pc = "validated"
    /\ tx' = [tx EXCEPT !.pc = "committed", !.due = rows[tx.fence].due]
    /\ Publish \/ Retire(tx.fence, "Failed") \/ (\E t \in Tokens : Save(t))
Release ==
    /\ tx.pc \in {"validated", "committed"} /\ tx' = Idle /\ UNCHANGED durable

Tick ==
    /\ now < Horizon /\ now' = now + 1
    /\ UNCHANGED <<speculate, durable, tx>>
Next ==
    \/ Tick
    \/ /\ UNCHANGED <<now, speculate>>
       /\ \/ /\ tx = Idle
             /\ \/ Claim \/ Speculate \/ Cancel
                \/ \E f \in Active : Reap(f)
                \/ \E f \in Fences \ WithState("Unused") : Deliver(f)
          \/ \E f \in Active : Renew(f)
          \/ Precheck \/ LockAttempt \/ Validate \/ Commit \/ Release

\* The effect may finish AFTER expiry. The locked validation is what must be live.
LiveAtValidation == tx.pc = "committed" => tx.checked < tx.due
RoundIsolation ==
    /\ round \in 0..Rounds
    /\ (step = "Running") = (Active # {})
    /\ (step = "Failed" => round = Rounds)
    /\ (round > 0 => Active \subseteq {Primary(round), Hedge(round)})
    /\ \A r \in 1..Rounds :
          /\ (Primary(r) \notin WithState("Unused")) = (r <= round)
          /\ (Hedge(r) \notin WithState("Unused") => speculate /\ r <= round)
Revocation ==
    /\ (tx.pc \in {"waiting", "locked", "validated"} => tx.fence \in Active)
    /\ (step \in {"Cancelled", "Succeeded"} => Active = {})
    /\ (WithState("Revoked") # {} => step \in {"Cancelled", "Succeeded"})
SinglePublication ==
    IF step = "Succeeded" THEN Len(effects) = 1 /\ WithState("Won") = {effects[1]}
    ELSE effects = <<>> /\ WithState("Won") = {}
CheckpointIntegrity ==
    /\ (speculate => receipts = {})
    /\ receipts = {writes[i] : i \in DOMAIN writes}
    /\ Cardinality(receipts) = Len(writes)
    /\ progress = IF writes = <<>> THEN "" ELSE writes[Len(writes)]
=============================================================================
