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
end Durque.Replay
