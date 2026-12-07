import Std

namespace Durque.Refill

-- Scale token amounts and the per-microsecond rate to common integral units.
-- Wakeups divides the shortfall by this rate, rounding up only on a residue.
def delay (need rate : Nat) := need / rate + if need % rate = 0 then 0 else 1

theorem firstTick (need rate ticks : Nat) (positive : 0 < rate) :
    delay need rate ≤ ticks ↔ need ≤ rate * ticks := by
  have := Nat.mod_add_div need rate
  have bound := Nat.mod_lt need positive
  unfold delay
  rcases Nat.lt_trichotomy (need / rate) ticks with later | same | earlier
  · have paid := Nat.mul_le_mul_left rate (Nat.succ_le_of_lt later)
    rw [Nat.mul_succ] at paid
    split <;> omega
  · subst ticks; split <;> omega
  · have short := Nat.mul_lt_mul_of_pos_left earlier positive
    split <;> omega

-- One configured bucket, unchanged between observations. Times count whole
-- microseconds from a common origin. Other admission gates may still block.
structure Bucket where
  token : Nat
  capacity : Nat
  balance : Nat
  rate : Nat
  updated : Nat
  room : token ≤ capacity
  positive : 0 < rate

-- An already funded bucket imposes no lower bound, even on clock rollback.
def Bucket.refill (b : Bucket) :=
  if b.balance < b.token then b.updated + delay (b.token - b.balance) b.rate else 0

-- Dispatch clamps negative elapsed time to zero and caps the balance.
def Bucket.eligible (b : Bucket) (due now : Nat) : Prop :=
  due ≤ now ∧ b.token ≤ min b.capacity (b.balance + b.rate * (now - b.updated))

theorem firstEligible (b : Bucket) (due now : Nat) :
    b.eligible due now ↔ max due b.refill ≤ now := by
  have room := b.room
  have paid := firstTick (b.token - b.balance) b.rate (now - b.updated) b.positive
  unfold Bucket.eligible Bucket.refill
  split
  · have zero := firstTick (b.token - b.balance) b.rate 0 b.positive
    rw [Nat.mul_zero] at zero
    omega
  · omega

-- Wakeups may discard deadlines outside the representable time range.
theorem unreachable (b : Bucket) (due now limit : Nat) (finite : now < limit)
    (outside : limit ≤ max due b.refill) : ¬ b.eligible due now := by
  rw [firstEligible]; omega

-- ORDER BY due LIMIT 1 before applying the shared gate equals MIN after it.
-- The seed is one job; empty and missing buckets supply no candidate.
theorem firstDue (gate first : Nat) (rest : List Nat) :
    max (rest.foldl min first) gate =
      (rest.map (fun due => max due gate)).foldl min (max first gate) := by
  induction rest generalizing first with
  | nil => rfl
  | cons d ds ih =>
    simp only [List.map_cons, List.foldl_cons, ih]
    rw [show max (min first d) gate = min (max first gate) (max d gate) by omega]

#print axioms firstTick
#print axioms firstEligible
#print axioms unreachable
#print axioms firstDue
end Durque.Refill
