import Std

namespace Durque.Refill

-- Scale token amounts and the per-microsecond rate to common integral units.
-- Wakeups divides the shortfall by this rate, rounding up only on a residue.
def delay (need rate : Nat) := need / rate + if need % rate = 0 then 0 else 1
end Durque.Refill
