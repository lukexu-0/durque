import Std

namespace Durque.Timing

-- TimingWheel uses the highest base-64 digit at which a future tick differs
-- from the cursor. High digits agree and this digit strictly increases.
def Placed (c d level : Nat) : Prop :=
  c / 64 ^ (level + 1) = d / 64 ^ (level + 1) ∧ c / 64 ^ level < d / 64 ^ level

def slot (d level : Nat) := level * 64 + d / 64 ^ level % 64

private theorem sameHigh {a b i j : Nat} (h : a / 64 ^ i = b / 64 ^ i) (le : i ≤ j) :
    a / 64 ^ j = b / 64 ^ j := by
  obtain ⟨k, rfl⟩ := Nat.exists_eq_add_of_le le
  rw [Nat.pow_add, ← Nat.div_div_eq_div_mul, ← Nat.div_div_eq_div_mul, h]

private theorem digits {c d t i : Nat} (a : Placed c d i) (b : Placed c t i) :
    slot d i ≤ slot t i ↔ d / 64 ^ i ≤ t / 64 ^ i := by
  have same := a.1.symm.trans b.1
  rw [Nat.pow_succ, ← Nat.div_div_eq_div_mul, ← Nat.div_div_eq_div_mul] at same
  unfold slot
  omega

-- Cascade visits occupied slots through slot(target), inclusive. None of the
-- due timers can lie beyond that prefix, no matter how long the clock jumped.
theorem noSkippedDeadline {c d t i j : Nat} (a : Placed c d i) (b : Placed c t j) (due : d ≤ t) :
    slot d i ≤ slot t j := by
  have le : d / 64 ^ i ≤ t / 64 ^ i := Nat.div_le_div_right due
  rcases Nat.lt_trichotomy i j with smaller | rfl | larger
  · unfold slot; omega
  · exact (digits a b).mpr le
  · have impossible := sameHigh b.1 larger
    have inc := a.2
    omega

-- An occupied slot not visited by cascade still represents the correct digit.
-- Cancellation may recompute its slot from the new cursor without moving it.
theorem untouched {c d t i j : Nat} (a : Placed c d i) (b : Placed c t j)
    (later : slot t j < slot d i) : Placed t d i := by
  rcases Nat.lt_trichotomy i j with smaller | rfl | larger
  · unfold slot at later; omega
  · exact ⟨b.1.symm.trans a.1, Nat.lt_of_not_ge (fun h => Nat.not_le_of_gt later ((digits a b).mpr h))⟩
  · exact ⟨(sameHigh b.1 (Nat.succ_le_succ (Nat.le_of_lt larger))).symm.trans a.1,
      (sameHigh b.1 larger) ▸ a.2⟩
end Durque.Timing
