import Std

namespace Durque.Admission

-- DispatchQueue.HEADS, next and settlePeers. A fixed eligible
-- head keeps its weight, cost and accumulated credit until served. Visits, not polls
-- or wall time, count: locks, changing eligibility and failed starts need not progress.
structure Head where
  deficit : Nat
  weight : Nat
  cost : Nat
  positive : 0 < weight
  bounded : cost ≤ 100

def Head.credit (h : Head) := if h.deficit = 0 then h.weight else h.deficit

def Head.need (h : Head) := (h.cost - h.credit + h.weight - 1) / h.weight

-- Reference recurrence: visit zero uses current credit; each miss earns one quantum.
def Head.visit (h : Head) : Nat → Nat
  | 0 => h.credit
  | n + 1 => h.visit n + h.weight

theorem jump (h : Head) (n : Nat) : h.visit n = h.credit + n * h.weight := by
  induction n with
  | zero => simp [Head.visit]
  | succ n ih => rw [Head.visit, ih, Nat.succ_mul, Nat.add_assoc]

theorem affordable (h : Head) (n : Nat) : h.cost ≤ h.visit n ↔ h.need ≤ n := by
  rw [jump, Head.need, ← Nat.le_mul_iff_le_left h.positive]
  omega

private theorem miss (h : Head) (n : Nat) : h.visit n < h.cost ↔ n < h.need := by
  rw [← Nat.not_le, affordable, Nat.not_le]
end Durque.Admission
