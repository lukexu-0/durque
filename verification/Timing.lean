import Std

namespace Durque.Timing

-- TimingWheel uses the highest base-64 digit at which a future tick differs
-- from the cursor. High digits agree and this digit strictly increases.
def Placed (c d level : Nat) : Prop :=
  c / 64 ^ (level + 1) = d / 64 ^ (level + 1) ∧ c / 64 ^ level < d / 64 ^ level

def slot (d level : Nat) := level * 64 + d / 64 ^ level % 64
end Durque.Timing
