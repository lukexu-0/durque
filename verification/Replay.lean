import Std

namespace Durque.Replay

-- Timeline compares signed ties from the seeded generator, then insertion order.
-- Sequence numbers must not wrap. The machine state includes the PRNG and queue;
-- firing a ticket includes any callbacks, cancellations and newly scheduled events.
structure Ticket where
  time : Nat
  phase : Nat
  tie : Int
  sequence : Nat

def earlier (a b : Ticket) : Prop :=
  a.time < b.time ∨ a.time = b.time ∧
    (a.phase < b.phase ∨ a.phase = b.phase ∧
      (a.tie < b.tie ∨ a.tie = b.tie ∧ a.sequence < b.sequence))

theorem tieBreak (a b : Ticket) (different : a ≠ b) : earlier a b ∨ earlier b a := by
  cases a; cases b; simp [earlier] at *; omega

variable {S : Type} (queued : S → Ticket → Prop) (fire : S → Ticket → S) (cut : Nat)

-- Finite advance through the cutoff. A newly created equal-time event is part of the
-- same advance. At every step it is the CURRENT queue, not an initial sorted list.
inductive Drain : S → List Ticket → S → Prop where
  | stop {s} (empty : ∀ t, queued s t → cut < t.time) : Drain s [] s
  | take {s t rest last} (present : queued s t) (due : t.time ≤ cut)
      (first : ∀ u, queued s u → ¬ earlier u t)
      (tail : Drain (fire s t) rest last) : Drain s (t :: rest) last

-- For fixed handlers and initial state there is only one delivered trace and final
-- state. This does not assume a fixed event count or a predetermined fault order.
theorem deterministic {start a b xs ys}
    (p : Drain queued fire cut start xs a) (q : Drain queued fire cut start ys b) :
    xs = ys ∧ a = b := by
  induction p generalizing ys b with
  | stop empty =>
    cases q with
    | stop => exact ⟨rfl, rfl⟩
    | take present due => exact False.elim (Nat.not_lt_of_ge due (empty _ present))
  | @take s t rest last present due first tail ih =>
    cases q with
    | stop empty => exact False.elim (Nat.not_lt_of_ge due (empty _ present))
    | @take _ u _ _ member _ least more =>
      have eq : t = u := by
        apply Classical.byContradiction
        intro h
        exact (tieBreak t u h).elim (least _ present) (first _ member)
      subst u
      obtain ⟨rfl, rfl⟩ := ih more
      exact ⟨rfl, rfl⟩

-- Simulation.linkChanged collapses healthy pulses. A partition at a tick prevents
-- that tick's renewal: the chosen pulse must be strictly before the fault.
theorem lastPulse (elapsed period : Nat) (away : 0 < elapsed) (ticks : 0 < period) :
    let n := (elapsed - 1) / period
    n * period < elapsed ∧ elapsed ≤ (n + 1) * period := by
  have lo := Nat.div_mul_le_self (elapsed - 1) period
  have hi : elapsed - 1 < ((elapsed - 1) / period + 1) * period :=
    (Nat.div_lt_iff_lt_mul ticks).mp (Nat.lt_succ_self _)
  dsimp only
  omega

#print axioms tieBreak
#print axioms deterministic
#print axioms lastPulse
end Durque.Replay
