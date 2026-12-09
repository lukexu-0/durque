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
end Durque.Replay
