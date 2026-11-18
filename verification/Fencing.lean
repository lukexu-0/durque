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

-- An accepted event denotes an actual worker mutation, not a duplicate save's no-op.
inductive Tx (p : Policy) (s : State) : Event → State → Prop where
  | idle : Tx p s .other s
  | claim (worker now ttl : Nat) (ready : s.terminal = none) (empty : ∀ k, s.active k = none) :
      Tx p s .other (s.issue p worker (now + ttl + 1) false)
  | hedge (worker now ttl : Nat) {k d} (enabled : p.speculative = true) (unused : s.hedged = false)
      (live : s.check k now = some d) (primary : k.hedge = false) :
      Tx p s .other (s.issue p worker (now + ttl + 1) true)
  | expire {k d now} (owned : s.active k = some d) (due : d ≤ now) :
      Tx p s .other (s.set k none)
  | revoke (openStep : s.terminal = none) : Tx p s .other (s.close .stopped)
  | pulse {k d now} (live : s.check k now = some d) (ttl : Nat) :
      Tx p s (.accepted k now .pulse) (s.set k (some (max d (now + ttl))))
  | fail {k d now} (live : s.check k now = some d) :
      Tx p s (.accepted k now .fail) (s.set k none)
  | save {k d now token} (live : s.check k now = some d) (exclusive : p.speculative = false)
      (newToken : token ∉ s.receipts) :
      Tx p s (.accepted k now (.save token)) { s with receipts := token :: s.receipts }
  | finish {k d now} (live : s.check k now = some d) (output : Nat) :
      Tx p s (.accepted k now (.finish output)) (s.close (.success output))

inductive Trace (p : Policy) (start : State) : State → Prop where
  | refl : Trace p start start
  | snoc {s e t} : Trace p start s → Tx p s e t → Trace p start t

variable {p : Policy} {s t u v : State} {k key : Key} {now later output token : Nat} {op : Write}

theorem postLock (h : Tx p s (.accepted k now op) t) :
    ∃ deadline, s.active k = some deadline ∧ now < deadline := by
  cases h <;> simp [State.check] at * <;> grind

-- Every active delivery is from this binding and round, including a surviving
-- sibling after failure. Its fence is covered by the no-reuse bound below.
theorem issued (trace : Trace p {} s) {d : Nat} (active : s.active k = some d) :
    k.scope = p.scope ∧ k.attempt = s.round ∧ k.fence ≤ s.high := by
  induction trace generalizing d with
  | refl => contradiction
  | snoc _ step ih =>
    cases step
    case idle => exact ih active
    all_goals simp [State.issue, State.set, State.close, State.check] at * <;> grind

-- In particular, a long wait can invalidate the very same row, even with no update.
example : let key := Key.mk 0 1 1 1 false
          let db := ({} : State).issue ⟨0, false⟩ 1 5 false
          db.check key 4 = some 5 ∧ db.check key 5 = none := by decide

-- Neither a new primary nor a hedge can be admitted after the winning transaction.
theorem frozen {outcome : Outcome} (trace : Trace p (s.close outcome) t) :
    t = s.close outcome := by
  induction trace with
  | refl => rfl
  | snoc _ step ih => subst_vars; cases step <;> simp_all [State.close, State.check]

-- The prefix is arbitrary: between any two proposed effects there is a finite Trace.
theorem oneWinner (first : Tx p s (.accepted k now (.finish output)) t)
    (between : Trace p t u) :
    u.terminal = some (.success output) ∧ ∀ key later op v, ¬ Tx p u (.accepted key later op) v := by
  cases first
  rw [frozen between]
  refine ⟨rfl, fun _ _ _ _ second => ?_⟩
  obtain ⟨_, owned, _⟩ := postLock second
  contradiction

-- High water marks and receipts survive retries. Once an issued identity disappears
-- it cannot be reactivated, even if the same worker takes every subsequent lease.
structure Preserves (s t : State) : Prop where
  high : s.high ≤ t.high
  gone : ∀ k, k.fence ≤ s.high → s.active k = none → t.active k = none
  saved : ∀ token, token ∈ s.receipts → token ∈ t.receipts

private theorem preservesTx {e : Event} (h : Tx p s e t) : Preserves s t := by
  cases h <;> constructor <;> simp [State.issue, State.set, State.close]
  case save.saved => exact fun _ h => Or.inr h
  case expire.gone | fail.gone => exact fun _ _ absent _ => absent
  all_goals
    intro other bound absent
    split
    · subst_vars <;> simp_all [State.check, Nat.not_succ_le_self]
    · exact absent

theorem preserves (trace : Trace p s t) : Preserves s t := by
  induction trace with
  | refl => exact ⟨Nat.le_refl _, fun _ _ h => h, fun _ h => h⟩
  | snoc _ step ih =>
    have next := preservesTx step
    exact ⟨Nat.le_trans ih.high next.high,
      fun k le h => next.gone k (Nat.le_trans le ih.high) (ih.gone k le h),
      fun x h => next.saved x (ih.saved x h)⟩

theorem oncePerToken (first : Tx p s (.accepted k now (.save token)) t)
    (between : Trace p t u) : ¬ Tx p u (.accepted key later (.save token)) v := by
  cases first
  have kept := (preserves between).saved token (by simp)
  intro second
  cases second
  contradiction

#print axioms postLock
#print axioms issued
#print axioms oneWinner
#print axioms preserves
#print axioms oncePerToken

end Durque.Fencing
