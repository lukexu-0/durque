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
end Durque.Refill
