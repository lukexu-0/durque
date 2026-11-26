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
end Durque.Timing
