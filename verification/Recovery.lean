import Std

namespace Durque.Recovery

-- The first revision contains all step names. Each atomic history header fixes a cut
-- through a chronological sequence of sparse changes on this immutable domain.
variable {Key Value : Type}
abbrev Snapshot (K V : Type) := K → V
abbrev Delta (K V : Type) := K → Option V

def applyDelta (s : Snapshot Key Value) (d : Delta Key Value) : Snapshot Key Value :=
  fun k => (d k).getD (s k)

-- Runs.view does an indexed backwards lookup per step, not a forward replay.
def newest (k : Key) : List (Delta Key Value) → Option Value
  | [] => none
  | d :: rest => (d k).or (newest k rest)
end Durque.Recovery
