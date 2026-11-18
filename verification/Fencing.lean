import Std

namespace Durque.Fencing

/- One run/step/phase and workflow binding (scope). Assume immutable attempt identities,
   fresh sequence values (ranked in issue order), lock-serialized changes with a fresh
   view of siblings, and one SQL transaction for effects, receipts and state. We model
   committed DB effects, not handler calls or external I/O. Failed/aborted requests
   stutter. Ignore scheduling delays and allow any number of retry rounds. -/
structure Policy where
  scope : Nat
  speculative : Bool -- false also for compensation

structure Key where
  scope : Nat
  worker : Nat
  attempt : Nat
  fence : Nat
  hedge : Bool
  deriving DecidableEq

inductive Outcome where
  | success (output : Nat)
  | stopped -- cancellation or exhaustion

structure State where
  high : Nat := 0
  round : Nat := 0
  hedged : Bool := false
  active : Key → Option Nat := fun _ => none -- database expiry, not the delivery's copy
  terminal : Option Outcome := none
  receipts : List Nat := [] -- token hashes, scoped to this phase, newest first

def State.set (s : State) (k : Key) (expiry : Option Nat) : State :=
  { s with active := fun other => if other = k then expiry else s.active other }

def State.issue (s : State) (p : Policy) (worker expiry : Nat) (hedge : Bool) : State :=
  let attempt := if hedge then s.round else s.round + 1
  let k := Key.mk p.scope worker attempt (s.high + 1) hedge
  { s.set k (some expiry) with high := k.fence, round := attempt, hedged := hedge }

def State.close (s : State) (result : Outcome) : State :=
  { s with terminal := some result, active := fun _ => none }

-- Attempts.FENCED / Dispatch.heartbeat: lookup by *all* identity fields and
-- compare clock_timestamp() after acquiring the attempt lock, not at request start.
def State.check (s : State) (k : Key) (locked : Nat) : Option Nat :=
  (s.active k).filter (locked < ·)

inductive Write where
  | pulse | fail | save (token : Nat) | finish (output : Nat)

inductive Event where
  | other
  | accepted (key : Key) (locked : Nat) (write : Write)
end Durque.Fencing
